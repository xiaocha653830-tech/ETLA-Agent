"""ETLA Hybrid 全链路自动协调端到端测试。

覆盖：
  - Analysis 成功 → 用户确认迁移 → 自动生成 Plan / Gate / 冻结 / 创建 Preparation
  - Gate 不通过 → 停止流程（rejected），不创建 Preparation
  - 单维审批（仅数据 / 仅安全）→ 继续等待另一维，绝不 Commit
  - 任一审批拒绝 → Hybrid 任务进入 rejected，禁止 Commit
  - 双维审批全部通过 → 自动 Commit 一次并原子绑定 execution_run_id
  - ExecutionRun 成功 → 自动触发全表聚合对账并完成 Hybrid 流程
  - ExecutionRun 失败 → Hybrid 任务进入 failed，不允许进入对账
  - 重复/并发推进 → 幂等，绝不产生重复 ExecutionRun
  - Worker / API 重启崩溃补偿 → maintenance.sweep 自动恢复未完成 Hybrid 任务
  - 普通 Migration → 保持原有人工冻结、人工审批与人工 Commit 行为不变
"""

from __future__ import annotations

import json
import uuid

import pytest
from langgraph.checkpoint.memory import InMemorySaver
from sqlalchemy import create_engine, select, text
from sqlalchemy.pool import StaticPool

from app.api.routes import analysis as analysis_route
from app.api.routes import pipelines as pipelines_route
from app.core.errors import DataplaneJobFailed
from app.models.approval import Preparation, PreparationStatus
from app.models.audit import AuditRecord
from app.models.datasource import MetadataProfile
from app.models.etla_task import EtlaTask, EtlaTaskStatus
from app.models.execution import ExecutionRun, ExecutionRunStatus, OutboxEvent
from app.models.version import PipelineVersion
from app.services import etla_orchestrator
from app.services.audit import (
    EVENT_ORCHESTRATOR_AUTO_COMMITTED,
    EVENT_ORCHESTRATOR_AUTO_PREPARED,
    EVENT_ORCHESTRATOR_RECONCILED,
    EVENT_ORCHESTRATOR_TASK_REJECTED,
)
from app.services.audit_verifier import verify_chain
from app.services.execution import ExecutionOutcome, run_execution
from app.services.gate import CheckResult, CheckStatus, GateReport
from app.services.llm import FakeLLMClient
from app.services.maintenance import sweep


class _SuccessPlane:
    def submit(self, command, *, db, on_poll=None):
        return ExecutionOutcome(read_rows=2, written_bytes=256, rejected_rows=0, published=True)


class _FailPlane:
    def submit(self, command, *, db, on_poll=None):
        raise DataplaneJobFailed("SeaTunnel 模拟作业失败")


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
                "name": "orders_to_dwd_orders",
                "description": "订单表全量同步",
                "source_table": "orders",
                "target_table": "dwd_orders",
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
                "field_mappings": [
                    {"source_field": "region", "target_field": "region", "sensitivity_level": "L2"},
                    {"source_field": "amount", "target_field": "amount", "sensitivity_level": "L2"},
                ],
                "quality_rules": [],
            },
            ensure_ascii=False,
        ),
    ]


@pytest.fixture()
def auto_world(client, session_factory, auth_headers):
    maker_headers = auth_headers("auto-maker@example.com")
    data_headers = auth_headers("auto-data@example.com")
    sec_headers = auth_headers("auto-sec@example.com")
    op_headers = auth_headers("auto-op@example.com")

    project = client.post(
        "/api/v1/projects", json={"name": "Hybrid自动编排项目"}, headers=maker_headers
    ).json()
    pid = project["id"]

    for email, role in (
        ("auto-data@example.com", "checker_data"),
        ("auto-sec@example.com", "checker_security"),
        ("auto-op@example.com", "operator"),
    ):
        resp = client.post(
            f"/api/v1/projects/{pid}/members",
            json={"email": email, "role": role},
            headers=maker_headers,
        )
        assert resp.status_code == 201, resp.text

    src_ds = client.post(
        "/api/v1/datasources",
        json={
            "project_id": pid,
            "name": "源MySQL",
            "type": "mysql",
            "config": {"host": "127.0.0.1", "port": 3306, "database": "biz"},
            "credential": {"username": "etl_w", "password": "w_pwd"},
            "readonly_credential": {"username": "etl_ro", "password": "ro_pwd"},
        },
        headers=maker_headers,
    ).json()
    tgt_ds = client.post(
        "/api/v1/datasources",
        json={
            "project_id": pid,
            "name": "目标Doris",
            "type": "doris",
            "config": {"host": "127.0.0.1", "port": 9030, "database": "dw"},
            "credential": {"username": "doris_w", "password": "dw_pwd"},
            "readonly_credential": {"username": "doris_ro", "password": "dro_pwd"},
        },
        headers=maker_headers,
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
        "project_id": pid,
        "maker": maker_headers,
        "checker_data": data_headers,
        "checker_security": sec_headers,
        "operator": op_headers,
        "src_ds_id": src_ds["id"],
        "tgt_ds_id": tgt_ds["id"],
        "src_engine": src_engine,
        "tgt_engine": tgt_engine,
    }
    src_engine.dispose()
    tgt_engine.dispose()


def _create_and_confirm_hybrid(client, world, monkeypatch) -> dict:
    monkeypatch.setattr(
        analysis_route,
        "open_readonly_engine",
        lambda ds: _wrap_engine(
            world["src_engine"] if str(ds.id) == world["src_ds_id"] else world["tgt_engine"]
        ),
    )
    monkeypatch.setattr(
        analysis_route,
        "get_llm_client",
        lambda: FakeLLMClient(
            [json.dumps({"sql": "SELECT region, SUM(amount) AS total FROM orders GROUP BY region"})]
        ),
    )
    created = client.post(
        "/api/v1/orchestrator/tasks",
        json={
            "project_id": world["project_id"],
            "user_prompt": "先统计订单金额分布，再同步迁移到 Doris",
            "mode": "hybrid",
            "source_datasource_id": world["src_ds_id"],
            "target_datasource_id": world["tgt_ds_id"],
        },
        headers=world["maker"],
    ).json()
    assert created["status"] == "awaiting_confirmation"

    monkeypatch.setattr(
        pipelines_route, "get_llm_client", lambda: FakeLLMClient(_etl_llm_responses())
    )
    monkeypatch.setattr(pipelines_route, "get_checkpointer", lambda: InMemorySaver())
    resp = client.post(
        f"/api/v1/orchestrator/tasks/{created['id']}/confirm-migration",
        json={"requirement": "按大区口径将 orders 同步到 dwd_orders"},
        headers=world["maker"],
    )
    assert resp.status_code == 200, resp.text
    return resp.json()


def test_hybrid_full_auto_chain_from_confirm_to_reconcile(
    client, auto_world, session_factory, monkeypatch
):
    """完整 Hybrid 自动闭环：确认 → 冻结/建准备单 → 双维审批 → 自动 Commit → 执行 → 自动对账。"""
    confirmed = _create_and_confirm_hybrid(client, auto_world, monkeypatch)
    assert confirmed["status"] == "awaiting_approval"
    assert confirmed["pipeline_version_id"] is not None
    assert confirmed["preparation_id"] is not None
    assert confirmed["execution_run_id"] is None

    # 审批台可识别该准备单归属 Hybrid 任务
    prep = client.get(
        f"/api/v1/preparations/{confirmed['preparation_id']}",
        headers=auto_world["checker_data"],
    ).json()
    assert prep["hybrid_task_id"] == confirmed["id"]
    slots = {a["dimension"]: a["id"] for a in prep["approvals"]}

    # 仅数据审批通过：必须继续等待安全审批，绝不 Commit
    r1 = client.post(
        f"/api/v1/approvals/{slots['data']}/decide",
        json={"decision": "approved", "comment": "数据口径核对无误"},
        headers=auto_world["checker_data"],
    )
    assert r1.status_code == 200, r1.text
    assert r1.json()["status"] == "pending"
    t_mid = client.get(
        f"/api/v1/orchestrator/tasks/{confirmed['id']}", headers=auto_world["maker"]
    ).json()
    assert t_mid["status"] == "awaiting_approval"
    assert t_mid["execution_run_id"] is None

    # 安全审批通过：自动触发 commit_preparation，绑定 execution_run_id，进入 executing_migration
    r2 = client.post(
        f"/api/v1/approvals/{slots['security']}/decide",
        json={"decision": "approved", "comment": "安全分级符合要求"},
        headers=auto_world["checker_security"],
    )
    assert r2.status_code == 200, r2.text
    assert r2.json()["status"] == "committed"

    t_exec = client.get(
        f"/api/v1/orchestrator/tasks/{confirmed['id']}", headers=auto_world["maker"]
    ).json()
    assert t_exec["status"] == "executing_migration"
    assert t_exec["execution_run_id"] is not None

    with session_factory() as db:
        runs = list(
            db.scalars(
                select(ExecutionRun).where(
                    ExecutionRun.preparation_id == uuid.UUID(confirmed["preparation_id"])
                )
            )
        )
        assert len(runs) == 1
        assert str(runs[0].id) == t_exec["execution_run_id"]
        outbox = list(db.scalars(select(OutboxEvent)))
        assert len(outbox) == 1

    # Worker 消费执行成功 → 自动触发全表聚合对账 → Hybrid 任务自动完成
    with session_factory() as db:
        finished_run = run_execution(
            db,
            run_id=uuid.UUID(t_exec["execution_run_id"]),
            worker_id=uuid.uuid4(),
            plane=_SuccessPlane(),
        )
        assert finished_run is not None
        assert finished_run.status is ExecutionRunStatus.SUCCEEDED

    t_done = client.get(
        f"/api/v1/orchestrator/tasks/{confirmed['id']}", headers=auto_world["maker"]
    ).json()
    assert t_done["status"] == "succeeded"
    assert t_done["reconciliation_report"] is not None
    assert t_done["reconciliation_report"]["consistent"] is True
    assert t_done["reconciliation_report"]["count"]["delta"] == 0

    with session_factory() as db:
        events = [r.event_type for r in db.scalars(select(AuditRecord))]
        assert EVENT_ORCHESTRATOR_AUTO_PREPARED in events
        assert EVENT_ORCHESTRATOR_AUTO_COMMITTED in events
        assert EVENT_ORCHESTRATOR_RECONCILED in events
        assert verify_chain(db, trigger="manual").status.value == "verified"


def test_hybrid_security_only_approval_waits_for_data(client, auto_world, monkeypatch):
    """只有安全审批通过时，继续等待数据审批，不允许提前 Commit。"""
    confirmed = _create_and_confirm_hybrid(client, auto_world, monkeypatch)
    prep = client.get(
        f"/api/v1/preparations/{confirmed['preparation_id']}",
        headers=auto_world["checker_security"],
    ).json()
    sec_id = next(a["id"] for a in prep["approvals"] if a["dimension"] == "security")

    resp = client.post(
        f"/api/v1/approvals/{sec_id}/decide",
        json={"decision": "approved", "comment": "安全审批通过"},
        headers=auto_world["checker_security"],
    )
    assert resp.status_code == 200
    assert resp.json()["status"] == "pending"

    t = client.get(
        f"/api/v1/orchestrator/tasks/{confirmed['id']}", headers=auto_world["maker"]
    ).json()
    assert t["status"] == "awaiting_approval"
    assert t["execution_run_id"] is None


def test_hybrid_gate_failure_stops_without_creating_preparation(
    client, auto_world, session_factory, monkeypatch
):
    """Gate 不通过时，任务停在 rejected，严禁创建 Preparation。"""
    monkeypatch.setattr(
        etla_orchestrator,
        "run_gate",
        lambda **kwargs: GateReport(
            passed=False,
            checks=[
                CheckResult(
                    name="schema_alignment",
                    status=CheckStatus.FAILED,
                    message="模拟静态门禁不通过",
                )
            ],
        ),
    )
    confirmed = _create_and_confirm_hybrid(client, auto_world, monkeypatch)
    assert confirmed["status"] == "rejected"
    assert confirmed["preparation_id"] is None
    assert "门禁未通过" in (confirmed["error"] or "")

    with session_factory() as db:
        assert list(db.scalars(select(Preparation))) == []
        events = [r.event_type for r in db.scalars(select(AuditRecord))]
        assert EVENT_ORCHESTRATOR_TASK_REJECTED in events


def test_hybrid_approval_rejection_blocks_commit(
    client, auto_world, session_factory, monkeypatch
):
    """任一审批拒绝时，Hybrid 任务进入 rejected，不允许 Commit。"""
    confirmed = _create_and_confirm_hybrid(client, auto_world, monkeypatch)
    prep = client.get(
        f"/api/v1/preparations/{confirmed['preparation_id']}",
        headers=auto_world["checker_data"],
    ).json()
    data_id = next(a["id"] for a in prep["approvals"] if a["dimension"] == "data")

    resp = client.post(
        f"/api/v1/approvals/{data_id}/decide",
        json={"decision": "rejected", "comment": "源表数据口径尚未对齐"},
        headers=auto_world["checker_data"],
    )
    assert resp.status_code == 200
    assert resp.json()["status"] == "rejected"

    t = client.get(
        f"/api/v1/orchestrator/tasks/{confirmed['id']}", headers=auto_world["maker"]
    ).json()
    assert t["status"] == "rejected"
    assert t["execution_run_id"] is None

    with session_factory() as db:
        assert list(db.scalars(select(ExecutionRun))) == []


def test_hybrid_execution_failure_marks_task_failed_and_blocks_reconcile(
    client, auto_world, session_factory, monkeypatch
):
    """ExecutionRun 失败时，Hybrid 任务进入 failed 且禁止进入对账。"""
    confirmed = _create_and_confirm_hybrid(client, auto_world, monkeypatch)
    prep = client.get(
        f"/api/v1/preparations/{confirmed['preparation_id']}",
        headers=auto_world["checker_data"],
    ).json()
    slots = {a["dimension"]: a["id"] for a in prep["approvals"]}
    client.post(
        f"/api/v1/approvals/{slots['data']}/decide",
        json={"decision": "approved"},
        headers=auto_world["checker_data"],
    )
    client.post(
        f"/api/v1/approvals/{slots['security']}/decide",
        json={"decision": "approved"},
        headers=auto_world["checker_security"],
    )
    t_exec = client.get(
        f"/api/v1/orchestrator/tasks/{confirmed['id']}", headers=auto_world["maker"]
    ).json()
    assert t_exec["status"] == "executing_migration"

    with session_factory() as db:
        failed_run = run_execution(
            db,
            run_id=uuid.UUID(t_exec["execution_run_id"]),
            worker_id=uuid.uuid4(),
            plane=_FailPlane(),
        )
        assert failed_run is not None
        assert failed_run.status is ExecutionRunStatus.FAILED

    t_failed = client.get(
        f"/api/v1/orchestrator/tasks/{confirmed['id']}", headers=auto_world["maker"]
    ).json()
    assert t_failed["status"] == "failed"
    assert t_failed["reconciliation_report"] is None

    rec_resp = client.post(
        f"/api/v1/orchestrator/tasks/{confirmed['id']}/reconcile",
        json={"execution_run_id": t_exec["execution_run_id"]},
        headers=auto_world["maker"],
    )
    assert rec_resp.status_code == 409


def test_hybrid_duplicate_advances_create_single_execution_run(
    client, auto_world, session_factory, monkeypatch
):
    """重复/并发触发审批推进与执行同步，绝不产生重复 ExecutionRun。"""
    confirmed = _create_and_confirm_hybrid(client, auto_world, monkeypatch)
    prep = client.get(
        f"/api/v1/preparations/{confirmed['preparation_id']}",
        headers=auto_world["checker_data"],
    ).json()
    slots = {a["dimension"]: a["id"] for a in prep["approvals"]}
    client.post(
        f"/api/v1/approvals/{slots['data']}/decide",
        json={"decision": "approved"},
        headers=auto_world["checker_data"],
    )
    client.post(
        f"/api/v1/approvals/{slots['security']}/decide",
        json={"decision": "approved"},
        headers=auto_world["checker_security"],
    )

    with session_factory() as db:
        task_obj = db.get(EtlaTask, uuid.UUID(confirmed["id"]))
        assert task_obj is not None
        first_run_id = task_obj.execution_run_id
        assert first_run_id is not None

        # 反复重入审批推进与执行同步，必须完全幂等
        for _ in range(3):
            etla_orchestrator.advance_hybrid_after_approval(
                db,
                preparation_id=uuid.UUID(confirmed["preparation_id"]),
                actor_user_id=task_obj.created_by,
            )
            etla_orchestrator.sync_hybrid_task_for_execution(db, run_id=first_run_id)

        runs = list(
            db.scalars(
                select(ExecutionRun).where(
                    ExecutionRun.preparation_id == uuid.UUID(confirmed["preparation_id"])
                )
            )
        )
        assert len(runs) == 1
        assert runs[0].id == first_run_id


def test_hybrid_crash_recovery_via_maintenance_sweep(
    client, auto_world, session_factory, monkeypatch
):
    """模拟 API/Worker 重启丢回调，验证 maintenance.sweep 可补偿推进审批 Commit 与自动对账。"""
    confirmed = _create_and_confirm_hybrid(client, auto_world, monkeypatch)

    # 场景 A：模拟双维审批已落库为 APPROVED，但自动 Commit 前进程崩溃
    with session_factory() as db:
        prep = db.get(Preparation, uuid.UUID(confirmed["preparation_id"]))
        assert prep is not None
        from app.models.approval import ApprovalDecision

        for a in prep.approvals:
            a.decision = ApprovalDecision.APPROVED
            a.approver_id = uuid.uuid4()
        prep.status = PreparationStatus.APPROVED
        db.commit()

        report_a = sweep(db)
        assert uuid.UUID(confirmed["id"]) in report_a.recovered_hybrid_tasks

        task_a = db.get(EtlaTask, uuid.UUID(confirmed["id"]))
        assert task_a is not None
        assert task_a.status is EtlaTaskStatus.EXECUTING_MIGRATION
        assert task_a.execution_run_id is not None
        exec_id = task_a.execution_run_id

    # 场景 B：模拟 ExecutionRun 已 SUCCEEDED，但自动对账前 Worker 崩溃
    with session_factory() as db:
        run = db.get(ExecutionRun, exec_id)
        assert run is not None
        run.status = ExecutionRunStatus.SUCCEEDED
        db.commit()

        report_b = sweep(db)
        assert uuid.UUID(confirmed["id"]) in report_b.recovered_hybrid_tasks

        task_b = db.get(EtlaTask, uuid.UUID(confirmed["id"]))
        assert task_b is not None
        assert task_b.status is EtlaTaskStatus.SUCCEEDED
        assert task_b.reconciliation_report is not None
        assert task_b.reconciliation_report["consistent"] is True


def test_ordinary_migration_keeps_manual_commit_behavior(
    client, auto_world, session_factory, monkeypatch
):
    """普通 ETL 迁移（非 Hybrid）在双维审批通过后保持人工 Commit，不被自动提交。"""
    monkeypatch.setattr(
        pipelines_route, "get_llm_client", lambda: FakeLLMClient(_etl_llm_responses())
    )
    monkeypatch.setattr(pipelines_route, "get_checkpointer", lambda: InMemorySaver())

    gen = client.post(
        "/api/v1/pipelines/generate",
        json={
            "project_id": auto_world["project_id"],
            "requirement": "将 orders 同步到 dwd_orders",
            "source_datasource_id": auto_world["src_ds_id"],
            "target_datasource_id": auto_world["tgt_ds_id"],
        },
        headers=auto_world["maker"],
    ).json()
    assert gen["status"] == "succeeded"

    with session_factory() as db:
        version = db.scalar(
            select(PipelineVersion).where(PipelineVersion.run_id == uuid.UUID(gen["run_id"]))
        )
        assert version is not None
        version_id = str(version.id)

    frozen = client.post(
        f"/api/v1/versions/{version_id}/freeze", headers=auto_world["maker"]
    ).json()
    assert frozen["status"] == "frozen"

    prep = client.post(
        "/api/v1/preparations",
        json={"version_id": version_id},
        headers=auto_world["maker"],
    ).json()
    assert prep["hybrid_task_id"] is None
    slots = {a["dimension"]: a["id"] for a in prep["approvals"]}

    client.post(
        f"/api/v1/approvals/{slots['data']}/decide",
        json={"decision": "approved"},
        headers=auto_world["checker_data"],
    )
    r2 = client.post(
        f"/api/v1/approvals/{slots['security']}/decide",
        json={"decision": "approved"},
        headers=auto_world["checker_security"],
    )
    assert r2.status_code == 200
    # 普通 ETL 停在 approved，等待操作员手动 POST /commits
    assert r2.json()["status"] == "approved"

    with session_factory() as db:
        assert list(db.scalars(select(ExecutionRun))) == []

    # 人工 Commit 正常工作
    commit_resp = client.post(
        "/api/v1/commits",
        json={
            "preparation_id": prep["id"],
            "expected_fingerprint": prep["fingerprint"],
        },
        headers=auto_world["operator"],
    )
    assert commit_resp.status_code == 202, commit_resp.text


def test_hybrid_clarification_resume_fills_plan_prompt_and_auto_prepares(
    client, auto_world, monkeypatch
):
    """Hybrid 经澄清中断后，resume 必须把补充答案传入 Plan Prompt 并自动完成冻结与准备单创建。"""
    monkeypatch.setattr(
        analysis_route,
        "open_readonly_engine",
        lambda ds: _wrap_engine(
            auto_world["src_engine"]
            if str(ds.id) == auto_world["src_ds_id"]
            else auto_world["tgt_engine"]
        ),
    )
    monkeypatch.setattr(
        analysis_route,
        "get_llm_client",
        lambda: FakeLLMClient(
            [json.dumps({"sql": "SELECT region, SUM(amount) AS total FROM orders GROUP BY region"})]
        ),
    )
    created = client.post(
        "/api/v1/orchestrator/tasks",
        json={
            "project_id": auto_world["project_id"],
            "user_prompt": "先统计订单金额，再同步迁移到 Doris",
            "mode": "hybrid",
            "source_datasource_id": auto_world["src_ds_id"],
            "target_datasource_id": auto_world["tgt_ds_id"],
        },
        headers=auto_world["maker"],
    ).json()

    clarify_responses = [
        # 1) 首次解析要求补充目标表名
        json.dumps(
            {
                "understood": "将 orders 同步到目标端",
                "source_table": "orders",
                "target_table": None,
                "need_clarification": [
                    {
                        "key": "target_table_name",
                        "question": "目标端需要新建表，请确认新表的名称？",
                        "hint": None,
                        "options": [],
                    }
                ],
            },
            ensure_ascii=False,
        ),
        # 2) resume 后重新解析 + 算子匹配 + 方案生成
        *_etl_llm_responses(),
    ]
    fake_llm = FakeLLMClient(clarify_responses)
    checkpointer = InMemorySaver()
    monkeypatch.setattr(pipelines_route, "get_llm_client", lambda: fake_llm)
    monkeypatch.setattr(pipelines_route, "get_checkpointer", lambda: checkpointer)

    first = client.post(
        f"/api/v1/orchestrator/tasks/{created['id']}/confirm-migration",
        json={"requirement": "将 orders 同步到目标库"},
        headers=auto_world["maker"],
    ).json()
    assert first["status"] == "awaiting_confirmation"
    assert first["pipeline_run_id"] is not None
    assert first["preparation_id"] is None

    resumed = client.post(
        f"/api/v1/pipelines/{first['pipeline_run_id']}/resume",
        json={"answers": {"target_table_name": "dwd_orders"}},
        headers=auto_world["maker"],
    )
    assert resumed.status_code == 200, resumed.text
    assert resumed.json()["status"] == "succeeded"

    # 验证补充答案确实注入到了 generate_plan 的 Prompt 中
    plan_prompt = "\n".join(m.content for m in fake_llm.calls[-1] if m.role == "user")
    assert "target_table_name：dwd_orders" in plan_prompt

    # 验证 resume 成功后自动完成了 Gate 冻结与准备单创建，进入 awaiting_approval
    updated_task = client.get(
        f"/api/v1/orchestrator/tasks/{created['id']}",
        headers=auto_world["maker"],
    ).json()
    assert updated_task["status"] == "awaiting_approval"
    assert updated_task["pipeline_version_id"] is not None
    assert updated_task["preparation_id"] is not None

