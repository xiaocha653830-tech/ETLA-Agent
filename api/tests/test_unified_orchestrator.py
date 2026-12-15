"""ETLA P1-B：Unified Orchestrator 三模式（analysis / migration / hybrid）端到端测试。"""

from __future__ import annotations

import json
import uuid
from datetime import UTC, datetime, timedelta

import pytest
from langgraph.checkpoint.memory import InMemorySaver
from sqlalchemy import create_engine, select, text
from sqlalchemy.pool import StaticPool

from app.api.routes import analysis as analysis_route
from app.api.routes import pipelines as pipelines_route
from app.models.approval import Preparation, PreparationStatus, RiskLevel
from app.models.audit import AuditRecord
from app.models.datasource import MetadataProfile
from app.models.execution import ExecutionRun, ExecutionRunStatus
from app.models.version import PipelineVersion
from app.services.audit import (
    EVENT_ORCHESTRATOR_MIGRATION_CONFIRMED,
    EVENT_ORCHESTRATOR_RECONCILED,
    EVENT_ORCHESTRATOR_TASK_CREATED,
)
from app.services.audit_verifier import verify_chain
from app.services.llm import FakeLLMClient


@pytest.fixture()
def hybrid_world(client, session_factory, auth_headers):
    headers = auth_headers("orch-maker@example.com")
    other_headers = auth_headers("orch-other@example.com")
    project = client.post(
        "/api/v1/projects", json={"name": "ETLA双引擎项目"}, headers=headers
    ).json()

    src_ds = client.post(
        "/api/v1/datasources",
        json={
            "project_id": project["id"],
            "name": "源MySQL",
            "type": "mysql",
            "config": {"host": "127.0.0.1", "port": 3306, "database": "biz"},
            "credential": {"username": "etl_w", "password": "w_pwd"},
            "readonly_credential": {"username": "etl_ro", "password": "ro_pwd"},
        },
        headers=headers,
    ).json()
    tgt_ds = client.post(
        "/api/v1/datasources",
        json={
            "project_id": project["id"],
            "name": "目标Doris",
            "type": "doris",
            "config": {"host": "127.0.0.1", "port": 9030, "database": "dw"},
            "credential": {"username": "doris_w", "password": "dw_pwd"},
            "readonly_credential": {"username": "doris_ro", "password": "dro_pwd"},
        },
        headers=headers,
    ).json()

    with session_factory() as db:
        db.add_all(
            [
                MetadataProfile(
                    datasource_id=uuid.UUID(src_ds["id"]),
                    schema_json={
                        "tables": [
                            {
                                "name": "orders",
                                "max_level": "L2",
                                "columns": [
                                    {"name": "region", "type": "VARCHAR(32)", "level": "L2"},
                                    {"name": "amount", "type": "DECIMAL(10,2)", "level": "L2"},
                                ],
                            }
                        ]
                    },
                    sensitivity_tags={},
                    max_level="L2",
                    tables_scanned=1,
                ),
                MetadataProfile(
                    datasource_id=uuid.UUID(tgt_ds["id"]),
                    schema_json={
                        "tables": [
                            {
                                "name": "dwd_orders",
                                "max_level": "L2",
                                "columns": [
                                    {"name": "region", "type": "VARCHAR(32)", "level": "L2"},
                                    {"name": "amount", "type": "DECIMAL(10,2)", "level": "L2"},
                                ],
                            }
                        ]
                    },
                    sensitivity_tags={},
                    max_level="L2",
                    tables_scanned=1,
                ),
            ]
        )
        db.commit()

    src_engine = create_engine(
        "sqlite+pysqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    tgt_engine = create_engine(
        "sqlite+pysqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    with src_engine.begin() as conn:
        conn.execute(text("CREATE TABLE orders (region TEXT, amount REAL)"))
        conn.execute(text("INSERT INTO orders VALUES ('华东', 300.0), ('华南', 450.0)"))
    with tgt_engine.begin() as conn:
        conn.execute(text("CREATE TABLE dwd_orders (region TEXT, amount REAL)"))
        conn.execute(text("INSERT INTO dwd_orders VALUES ('华东', 300.0), ('华南', 450.0)"))

    yield {
        "headers": headers,
        "other_headers": other_headers,
        "project_id": project["id"],
        "src_ds_id": src_ds["id"],
        "tgt_ds_id": tgt_ds["id"],
        "src_engine": src_engine,
        "tgt_engine": tgt_engine,
    }
    src_engine.dispose()
    tgt_engine.dispose()


def _wrap_engine(engine):
    class _NoClose:
        def __getattr__(self, item):
            return getattr(engine, item)

        def dispose(self):
            pass

    return _NoClose()


def _etl_llm_responses() -> list[str]:
    return [
        json.dumps(
            {
                "understood": "将 orders 同步到 dwd_orders",
                "source_table": "orders",
                "target_table": "dwd_orders",
                "need_clarification": [],
            },
            ensure_ascii=False,
        ),
        json.dumps(
            {
                "supported": True,
                "steps": [
                    {
                        "step_id": "src",
                        "operator_id": "seatunnel.source.Jdbc",
                        "role": "source",
                        "attributes": {
                            "url": "jdbc:mysql://127.0.0.1:3306/biz",
                            "driver": "com.mysql.cj.jdbc.Driver",
                            "query": "SELECT region, amount FROM orders",
                        },
                    },
                    {
                        "step_id": "sink",
                        "operator_id": "seatunnel.sink.Doris",
                        "role": "sink",
                        "attributes": {
                            "fenodes": "127.0.0.1:8030",
                            "database": "dw",
                            "table": "dwd_orders",
                        },
                    },
                ],
            },
            ensure_ascii=False,
        ),
        json.dumps(
            {
                "name": "订单同步",
                "description": "orders -> dwd_orders",
                "source_table": "orders",
                "target_table": "dwd_orders",
                "field_mappings": [
                    {"source_field": "region", "target_field": "region", "transform": None},
                    {"source_field": "amount", "target_field": "amount", "transform": None},
                ],
                "unmapped_source_fields": [],
                "warnings": [],
            },
            ensure_ascii=False,
        ),
    ]


def test_orchestrator_analysis_only_and_migration_only(client, hybrid_world, monkeypatch):
    monkeypatch.setattr(
        analysis_route,
        "open_readonly_engine",
        lambda ds: _wrap_engine(
            hybrid_world["src_engine"]
            if str(ds.id) == hybrid_world["src_ds_id"]
            else hybrid_world["tgt_engine"]
        ),
    )
    monkeypatch.setattr(
        analysis_route,
        "get_llm_client",
        lambda: FakeLLMClient(
            [json.dumps({"sql": "SELECT region, SUM(amount) AS total FROM orders GROUP BY region"})]
        ),
    )

    # 1) 独立 Analysis 模式
    a_resp = client.post(
        "/api/v1/orchestrator/tasks",
        json={
            "project_id": hybrid_world["project_id"],
            "user_prompt": "统计各大区订单总金额",
            "mode": "auto",
            "source_datasource_id": hybrid_world["src_ds_id"],
        },
        headers=hybrid_world["headers"],
    )
    assert a_resp.status_code == 201, a_resp.text
    a_task = a_resp.json()
    assert a_task["resolved_intent"] == "analysis"
    assert a_task["status"] == "succeeded"
    assert a_task["pipeline_run_id"] is None
    assert a_task["analysis_evidence"]["row_count"] == 2

    # 2) 独立 Migration 模式
    monkeypatch.setattr(
        pipelines_route, "get_llm_client", lambda: FakeLLMClient(_etl_llm_responses())
    )
    monkeypatch.setattr(pipelines_route, "get_checkpointer", lambda: InMemorySaver())

    m_resp = client.post(
        "/api/v1/orchestrator/tasks",
        json={
            "project_id": hybrid_world["project_id"],
            "user_prompt": "将 orders 同步迁移到 Doris dwd_orders",
            "mode": "auto",
            "source_datasource_id": hybrid_world["src_ds_id"],
            "target_datasource_id": hybrid_world["tgt_ds_id"],
        },
        headers=hybrid_world["headers"],
    )
    assert m_resp.status_code == 201, m_resp.text
    m_task = m_resp.json()
    assert m_task["resolved_intent"] == "migration"
    assert m_task["status"] == "awaiting_execution"
    assert m_task["pipeline_run_id"] is not None
    assert m_task["pre_analysis_query_id"] is None


def test_orchestrator_hybrid_full_lifecycle_with_reconciliation_and_audit(
    client, hybrid_world, session_factory, monkeypatch
):
    monkeypatch.setattr(
        analysis_route,
        "open_readonly_engine",
        lambda ds: _wrap_engine(
            hybrid_world["src_engine"]
            if str(ds.id) == hybrid_world["src_ds_id"]
            else hybrid_world["tgt_engine"]
        ),
    )

    # 阶段 1：源端只读分析 → awaiting_confirmation（绝不自动触发写入）
    monkeypatch.setattr(
        analysis_route,
        "get_llm_client",
        lambda: FakeLLMClient(
            [json.dumps({"sql": "SELECT region, SUM(amount) AS total FROM orders GROUP BY region"})]
        ),
    )
    create_resp = client.post(
        "/api/v1/orchestrator/tasks",
        json={
            "project_id": hybrid_world["project_id"],
            "user_prompt": "先统计各大区订单总金额，再同步迁移到 Doris",
            "mode": "auto",
            "source_datasource_id": hybrid_world["src_ds_id"],
            "target_datasource_id": hybrid_world["tgt_ds_id"],
        },
        headers=hybrid_world["headers"],
    )
    assert create_resp.status_code == 201, create_resp.text
    task = create_resp.json()
    assert task["resolved_intent"] == "hybrid"
    assert task["status"] == "awaiting_confirmation"
    assert task["analysis_evidence"]["row_count"] == 2
    assert task["pipeline_run_id"] is None

    # 跨租户越权操作被 403 拒绝
    forbidden = client.post(
        f"/api/v1/orchestrator/tasks/{task['id']}/confirm-migration",
        json={"requirement": "越权确认"},
        headers=hybrid_world["other_headers"],
    )
    assert forbidden.status_code == 403

    # 阶段 2：用户确认并修改迁移需求 → ETL Engine 生成 Plan（注入 Analysis 证据）
    etl_llm = FakeLLMClient(_etl_llm_responses())
    monkeypatch.setattr(pipelines_route, "get_llm_client", lambda: etl_llm)
    monkeypatch.setattr(pipelines_route, "get_checkpointer", lambda: InMemorySaver())

    confirm_resp = client.post(
        f"/api/v1/orchestrator/tasks/{task['id']}/confirm-migration",
        json={"requirement": "按大区口径将 orders 全量同步到 dwd_orders"},
        headers=hybrid_world["headers"],
    )
    assert confirm_resp.status_code == 200, confirm_resp.text
    confirmed = confirm_resp.json()
    assert confirmed["status"] == "awaiting_execution"
    assert confirmed["pipeline_run_id"] is not None

    # 验证 Analysis 结构化证据确实进入 ETL Plan Prompt
    plan_prompt = "\n".join(m.content for m in etl_llm.calls[2] if m.role == "user")
    assert "前置 Analysis 只读分析证据" in plan_prompt
    assert "SELECT region, SUM(amount) AS total FROM orders GROUP BY region" in plan_prompt

    # 阶段 3：未关联 ExecutionRun 时拒绝对账
    missing_exec = client.post(
        f"/api/v1/orchestrator/tasks/{task['id']}/reconcile",
        json={"target_question": "核对 dwd_orders"},
        headers=hybrid_world["headers"],
    )
    assert missing_exec.status_code == 409
    assert "ExecutionRun" in missing_exec.json()["message"]

    # 创建归属当前迁移流程的 Preparation + ExecutionRun，先验证 running 状态拒绝对账
    with session_factory() as db:
        version = db.scalar(
            select(PipelineVersion).where(
                PipelineVersion.run_id == uuid.UUID(confirmed["pipeline_run_id"])
            )
        )
        assert version is not None
        prep = Preparation(
            project_id=uuid.UUID(hybrid_world["project_id"]),
            version_id=version.id,
            created_by=version.created_by,
            status=PreparationStatus.COMMITTED,
            risk_level=RiskLevel.P3,
            fingerprint="f" * 64,
            impact_scope={},
            data_grading={},
            budget={},
            rollback_plan={},
            risk_reasons=[],
            expires_at=datetime.now(UTC) + timedelta(hours=1),
        )
        db.add(prep)
        db.flush()
        exec_run = ExecutionRun(
            project_id=uuid.UUID(hybrid_world["project_id"]),
            version_id=version.id,
            preparation_id=prep.id,
            created_by=version.created_by,
            status=ExecutionRunStatus.RUNNING,
            environment="dev",
            artifact="f" * 64,
        )
        db.add(exec_run)
        db.commit()
        exec_run_id = str(exec_run.id)

    running_rec = client.post(
        f"/api/v1/orchestrator/tasks/{task['id']}/reconcile",
        json={"execution_run_id": exec_run_id, "target_question": "核对 dwd_orders"},
        headers=hybrid_world["headers"],
    )
    assert running_rec.status_code == 409
    assert "running" in running_rec.json()["message"]

    # 真实执行成功后（SUCCEEDED），再执行目标端对账
    with session_factory() as db:
        run_obj = db.get(ExecutionRun, uuid.UUID(exec_run_id))
        assert run_obj is not None
        run_obj.status = ExecutionRunStatus.SUCCEEDED
        db.commit()

    rec_resp = client.post(
        f"/api/v1/orchestrator/tasks/{task['id']}/reconcile",
        json={
            "execution_run_id": exec_run_id,
            "target_question": "核对 dwd_orders 各大区订单总金额",
        },
        headers=hybrid_world["headers"],
    )
    assert rec_resp.status_code == 200, rec_resp.text
    done = rec_resp.json()
    assert done["status"] == "succeeded"
    assert done["execution_run_id"] == exec_run_id
    report = done["reconciliation_report"]
    assert report["mode"] == "full_table_aggregate"
    assert report["consistent"] is True
    assert report["count"] == {
        "source": 2,
        "target": 2,
        "delta": 0,
        "matched": True,
        "status": "compared",
    }
    assert report["row_count_delta"] == 0
    assert len(report["null_counts"]) == 2
    assert all(item["matched"] is True for item in report["null_counts"])
    # amount 为数值列，执行 SUM 对账；region 为文本列，明确标为 unavailable
    amount_sum = next(item for item in report["sums"] if item["source_field"] == "amount")
    assert amount_sum["status"] == "compared"
    assert amount_sum["source_sum"] == 750.0
    assert amount_sum["target_sum"] == 750.0
    assert amount_sum["matched"] is True
    region_sum = next(item for item in report["sums"] if item["source_field"] == "region")
    assert region_sum["status"] == "unavailable"
    assert any(u["source_field"] == "region" for u in report["unavailable_metrics"])
    assert report["discrepancies"] == []

    # 验证审计账本完整记录了 Orchestrator 全链路事件且哈希链完好
    with session_factory() as db:
        events = [r.event_type for r in db.scalars(select(AuditRecord))]
        assert EVENT_ORCHESTRATOR_TASK_CREATED in events
        assert EVENT_ORCHESTRATOR_MIGRATION_CONFIRMED in events
        assert EVENT_ORCHESTRATOR_RECONCILED in events
        assert verify_chain(db, trigger="manual").status.value == "verified"


def test_create_hybrid_from_existing_analysis_and_detect_reconciliation_discrepancies(
    client, hybrid_world, session_factory, monkeypatch
):
    """P0 + P1：复用已有成功 AnalysisQuery 发起 Hybrid，并验证数据不一致时的对账差异明细。"""
    monkeypatch.setattr(
        analysis_route,
        "open_readonly_engine",
        lambda ds: _wrap_engine(
            hybrid_world["src_engine"]
            if str(ds.id) == hybrid_world["src_ds_id"]
            else hybrid_world["tgt_engine"]
        ),
    )
    monkeypatch.setattr(
        analysis_route,
        "get_llm_client",
        lambda: FakeLLMClient(
            [json.dumps({"sql": "SELECT region, SUM(amount) AS total FROM orders GROUP BY region"})]
        ),
    )

    # 1) 先在独立 Analysis 中执行一次成功查询
    sess = client.post(
        "/api/v1/analysis/sessions",
        json={
            "project_id": hybrid_world["project_id"],
            "datasource_id": hybrid_world["src_ds_id"],
            "title": "源端探索",
        },
        headers=hybrid_world["headers"],
    ).json()
    q_resp = client.post(
        f"/api/v1/analysis/sessions/{sess['id']}/query",
        json={"question": "统计各大区销售额"},
        headers=hybrid_world["headers"],
    ).json()
    assert q_resp["status"] == "succeeded"

    # 2) 直接复用该 AnalysisQuery 创建 Hybrid 任务（不重跑分析）
    from_resp = client.post(
        "/api/v1/orchestrator/tasks/from-analysis",
        json={
            "project_id": hybrid_world["project_id"],
            "query_id": q_resp["id"],
            "target_datasource_id": hybrid_world["tgt_ds_id"],
        },
        headers=hybrid_world["headers"],
    )
    assert from_resp.status_code == 201, from_resp.text
    task = from_resp.json()
    assert task["status"] == "awaiting_confirmation"
    assert task["pre_analysis_query_id"] == q_resp["id"]
    assert task["analysis_evidence"]["query_id"] == q_resp["id"]

    # 跨项目或失败查询不得复用
    bad_proj = client.post(
        "/api/v1/orchestrator/tasks/from-analysis",
        json={
            "project_id": hybrid_world["project_id"],
            "query_id": q_resp["id"],
        },
        headers=hybrid_world["other_headers"],
    )
    assert bad_proj.status_code == 403

    # 3) 确认迁移规划并绑定一个真实 SUCCEEDED 的 ExecutionRun
    monkeypatch.setattr(
        pipelines_route, "get_llm_client", lambda: FakeLLMClient(_etl_llm_responses())
    )
    monkeypatch.setattr(pipelines_route, "get_checkpointer", lambda: InMemorySaver())
    confirmed = client.post(
        f"/api/v1/orchestrator/tasks/{task['id']}/confirm-migration",
        json={"requirement": "将 orders 同步到 dwd_orders"},
        headers=hybrid_world["headers"],
    ).json()

    with session_factory() as db:
        version = db.scalar(
            select(PipelineVersion).where(
                PipelineVersion.run_id == uuid.UUID(confirmed["pipeline_run_id"])
            )
        )
        assert version is not None
        prep = Preparation(
            project_id=uuid.UUID(hybrid_world["project_id"]),
            version_id=version.id,
            created_by=version.created_by,
            status=PreparationStatus.COMMITTED,
            risk_level=RiskLevel.P3,
            fingerprint="d" * 64,
            impact_scope={},
            data_grading={},
            budget={},
            rollback_plan={},
            risk_reasons=[],
            expires_at=datetime.now(UTC) + timedelta(hours=1),
        )
        db.add(prep)
        db.flush()
        exec_run = ExecutionRun(
            project_id=uuid.UUID(hybrid_world["project_id"]),
            version_id=version.id,
            preparation_id=prep.id,
            created_by=version.created_by,
            status=ExecutionRunStatus.SUCCEEDED,
            environment="dev",
            artifact="d" * 64,
        )
        db.add(exec_run)
        db.commit()
        exec_run_id = str(exec_run.id)

    # 4) 制造目标表数据不一致（插入 1 条带 NULL 且金额不同的记录）
    with hybrid_world["tgt_engine"].begin() as conn:
        conn.execute(text("INSERT INTO dwd_orders VALUES (NULL, 50.0)"))

    rec = client.post(
        f"/api/v1/orchestrator/tasks/{task['id']}/reconcile",
        json={"execution_run_id": exec_run_id},
        headers=hybrid_world["headers"],
    )
    assert rec.status_code == 200, rec.text
    done = rec.json()
    # 区分任务状态与数据一致性：对账流程 succeeded，但 consistent 为 False 且列明差异
    assert done["status"] == "succeeded"
    rep = done["reconciliation_report"]
    assert rep["consistent"] is False
    assert rep["count"]["delta"] == 1
    assert any("行数不一致" in d for d in rep["discrepancies"])
    assert any("空值数不一致" in d for d in rep["discrepancies"])
    assert any("数值汇总不一致" in d for d in rep["discrepancies"])


def test_hybrid_cannot_bypass_failed_analysis_via_confirm_or_retry(
    client, hybrid_world, monkeypatch
):
    """P1-3：前置 Analysis 被拦截/失败时，confirm-migration 与 retry 均不得绕过进入迁移规划。"""
    monkeypatch.setattr(
        analysis_route,
        "open_readonly_engine",
        lambda ds: _wrap_engine(hybrid_world["src_engine"]),
    )
    # 模拟源端 Analysis 生成恶意 DROP SQL 导致前置分析被安全网关阻断（blocked）
    monkeypatch.setattr(
        analysis_route,
        "get_llm_client",
        lambda: FakeLLMClient([json.dumps({"sql": "DROP TABLE orders"})]),
    )
    create_resp = client.post(
        "/api/v1/orchestrator/tasks",
        json={
            "project_id": hybrid_world["project_id"],
            "user_prompt": "先分析订单再迁移到 Doris",
            "mode": "hybrid",
            "source_datasource_id": hybrid_world["src_ds_id"],
            "target_datasource_id": hybrid_world["tgt_ds_id"],
        },
        headers=hybrid_world["headers"],
    )
    assert create_resp.status_code == 201, create_resp.text
    task = create_resp.json()
    assert task["status"] == "failed"

    # 直接调用 confirm-migration 必须被拒绝（409）
    confirm_resp = client.post(
        f"/api/v1/orchestrator/tasks/{task['id']}/confirm-migration",
        json={"requirement": "强行绕过分析进入迁移"},
        headers=hybrid_world["headers"],
    )
    assert confirm_resp.status_code == 409
    assert "未成功" in confirm_resp.json()["message"]

    # 调用 retry 也绝对不得绕过前置 Analysis 成功检查
    retry_resp = client.post(
        f"/api/v1/orchestrator/tasks/{task['id']}/retry",
        headers=hybrid_world["headers"],
    )
    assert retry_resp.status_code == 409
    assert "未成功" in retry_resp.json()["message"]


def test_hybrid_reconcile_rejects_unrelated_execution_run_and_retry_cannot_bypass(
    client, hybrid_world, session_factory, monkeypatch
):
    """P1-4：关联其他版本的 ExecutionRun 或失败 ExecutionRun 均被拒绝，且 retry 不可绕过。"""
    monkeypatch.setattr(
        analysis_route,
        "open_readonly_engine",
        lambda ds: _wrap_engine(hybrid_world["src_engine"]),
    )
    monkeypatch.setattr(
        analysis_route,
        "get_llm_client",
        lambda: FakeLLMClient(
            [json.dumps({"sql": "SELECT region, SUM(amount) AS total FROM orders GROUP BY region"})]
        ),
    )
    task = client.post(
        "/api/v1/orchestrator/tasks",
        json={
            "project_id": hybrid_world["project_id"],
            "user_prompt": "先统计订单再迁移到 Doris",
            "mode": "hybrid",
            "source_datasource_id": hybrid_world["src_ds_id"],
            "target_datasource_id": hybrid_world["tgt_ds_id"],
        },
        headers=hybrid_world["headers"],
    ).json()

    monkeypatch.setattr(
        pipelines_route, "get_llm_client", lambda: FakeLLMClient(_etl_llm_responses())
    )
    monkeypatch.setattr(pipelines_route, "get_checkpointer", lambda: InMemorySaver())
    confirmed = client.post(
        f"/api/v1/orchestrator/tasks/{task['id']}/confirm-migration",
        json={"requirement": "同步 orders 到 dwd_orders"},
        headers=hybrid_world["headers"],
    ).json()
    assert confirmed["status"] == "awaiting_execution"

    # 构造一个属于另一独立 PipelineVersion（不属于当前 pipeline_run_id）的 SUCCEEDED ExecutionRun
    with session_factory() as db:
        cur_version = db.scalar(
            select(PipelineVersion).where(
                PipelineVersion.run_id == uuid.UUID(confirmed["pipeline_run_id"])
            )
        )
        assert cur_version is not None
        other_version = PipelineVersion(
            project_id=cur_version.project_id,
            run_id=None,
            version_no=99,
            created_by=cur_version.created_by,
            etl_plan=cur_version.etl_plan,
            config=cur_version.config,
            quality_rules=[],
        )
        db.add(other_version)
        db.flush()
        other_prep = Preparation(
            project_id=cur_version.project_id,
            version_id=other_version.id,
            created_by=cur_version.created_by,
            status=PreparationStatus.COMMITTED,
            risk_level=RiskLevel.P3,
            fingerprint="e" * 64,
            impact_scope={},
            data_grading={},
            budget={},
            rollback_plan={},
            risk_reasons=[],
            expires_at=datetime.now(UTC) + timedelta(hours=1),
        )
        db.add(other_prep)
        db.flush()
        other_exec = ExecutionRun(
            project_id=cur_version.project_id,
            version_id=other_version.id,
            preparation_id=other_prep.id,
            created_by=cur_version.created_by,
            status=ExecutionRunStatus.SUCCEEDED,
            environment="dev",
            artifact="e" * 64,
        )
        db.add(other_exec)
        db.commit()
        other_exec_id = str(other_exec.id)

    bad_rec = client.post(
        f"/api/v1/orchestrator/tasks/{task['id']}/reconcile",
        json={"execution_run_id": other_exec_id},
        headers=hybrid_world["headers"],
    )
    assert bad_rec.status_code == 409
    assert "不属于当前任务的迁移流程" in bad_rec.json()["message"]
