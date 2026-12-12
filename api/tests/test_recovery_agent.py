"""P2 执行故障诊断与恢复 Agent 测试（只读诊断 + 提案 + 新草稿采纳 + RBAC）。"""

import json
import uuid
from datetime import UTC, datetime

import pytest
from fastapi.testclient import TestClient

from app.core.errors import ResourceConflict
from app.models.datasource import Datasource, DatasourceStatus, DatasourceType, MetadataProfile
from app.models.execution import ExecutionRun, ExecutionRunStatus, RunEvent
from app.models.identity import Membership, UserRole
from app.models.quality import QualityReport
from app.models.version import PipelineVersion, VersionStatus
from app.services.execution import EVENT_BUDGET_EXCEEDED, EVENT_FAILED, record_event
from app.services.llm import FakeLLMClient, LLMToolResponse, ToolCall
from app.services.recovery_agent import (
    EVENT_DIAGNOSED,
    apply_recovery_proposal,
    diagnose_run,
)


def _setup_failed_run_with_profiles(db, execution_world):
    """给 execution_world 补齐真实两端数据源、探查记录、有效方案与失败事件。"""
    src_ds = Datasource(
        project_id=execution_world.project_id,
        name="订单源库",
        type=DatasourceType.MYSQL,
        config={"host": "127.0.0.1", "port": 3306, "database": "demo"},
        status=DatasourceStatus.PROFILED,
    )
    tgt_ds = Datasource(
        project_id=execution_world.project_id,
        name="数仓目标库",
        type=DatasourceType.DORIS,
        config={"host": "127.0.0.1", "port": 8030, "database": "ods"},
        status=DatasourceStatus.PROFILED,
    )
    db.add_all([src_ds, tgt_ds])
    db.flush()

    src_profile = MetadataProfile(
        datasource_id=src_ds.id,
        schema_json={
            "tables": [
                {
                    "name": "orders",
                    "max_level": "L2",
                    "columns": [
                        {"name": "order_id", "type": "BIGINT", "level": "L2"},
                        {"name": "order_date_str", "type": "VARCHAR(20)", "level": "L2"},
                    ],
                }
            ]
        },
        sensitivity_tags={},
        max_level="L2",
        tables_scanned=1,
    )
    tgt_profile = MetadataProfile(
        datasource_id=tgt_ds.id,
        schema_json={
            "tables": [
                {
                    "name": "ods_orders",
                    "max_level": "L2",
                    "columns": [
                        {"name": "order_id", "type": "BIGINT", "level": "L2"},
                        {"name": "order_date", "type": "DATE", "level": "L2"},
                    ],
                }
            ]
        },
        sensitivity_tags={},
        max_level="L2",
        tables_scanned=1,
    )
    db.add_all([src_profile, tgt_profile])
    db.flush()

    version = db.get(PipelineVersion, execution_world.version_id)
    version.source_profile_id = src_profile.id
    version.target_profile_id = tgt_profile.id
    version.etl_plan = {
        "name": "订单同步",
        "description": "将 orders 同步到 ods_orders",
        "source_datasource_id": str(src_ds.id),
        "target_datasource_id": str(tgt_ds.id),
        "source_table": "orders",
        "target_table": "ods_orders",
        "steps": [
            {
                "step_id": "src",
                "operator_id": "seatunnel.source.Jdbc",
                "role": "source",
                "attributes": {
                    "url": "jdbc:mysql://127.0.0.1:3306/demo",
                    "driver": "com.mysql.cj.jdbc.Driver",
                    "query": "SELECT order_id, order_date_str FROM orders",
                },
            },
            {
                "step_id": "snk",
                "operator_id": "seatunnel.sink.Doris",
                "role": "sink",
                "attributes": {
                    "fenodes": "127.0.0.1:8030",
                    "database": "ods",
                    "table": "ods_orders",
                },
            },
        ],
        "field_mappings": [
            {"source_field": "order_id", "target_field": "order_id", "transform": None},
            {"source_field": "order_date_str", "target_field": "order_date", "transform": None},
        ],
        "quality_rules": [],
    }
    version.quality_rules = [
        {
            "field": "order_id",
            "rule": "not_null",
            "params": {},
            "error_code": "ORDER_ID_NULL",
            "action": "reject",
        }
    ]

    run = db.get(ExecutionRun, execution_world.run_id)
    run.status = ExecutionRunStatus.FAILED
    run.error = (
        "Target column type mismatch: "
        "orders.order_date_str(VARCHAR) -> ods_orders.order_date(DATE)"
    )
    run.finished_at = datetime.now(UTC)
    db.commit()

    record_event(
        db,
        run,
        EVENT_FAILED,
        message=run.error,
        output_snapshot={"table": "ods_orders", "column": "order_date"},
    )
    return run, version


def test_type_mismatch_failure_diagnoses_and_applies_as_new_draft_version(
    session_factory, execution_world
):
    with session_factory() as db:
        run, parent_version = _setup_failed_run_with_profiles(db, execution_world)

        llm = FakeLLMClient(
            [
                LLMToolResponse(
                    tool_calls=(
                        ToolCall(id="c1", name="get_run_failure_context", arguments={"limit": 10}),
                        ToolCall(id="c2", name="inspect_version_plan", arguments={}),
                        ToolCall(
                            id="c3",
                            name="describe_table",
                            arguments={"side": "target", "table_name": "ods_orders"},
                        ),
                    )
                ),
                json.dumps(
                    {
                        "root_cause_category": "type_mismatch",
                        "summary": (
                            "源字段 order_date_str(VARCHAR) 写入目标 DATE 列"
                            "缺少 cast_date 转换"
                        ),
                        "evidence": [
                            "run.failed 报 Target column type mismatch",
                            "目标列 ods_orders.order_date 类型为 DATE",
                        ],
                        "recommended_action": "patch_plan",
                        "plan_patch": {
                            "field_mappings": [
                                {
                                    "source_field": "order_id",
                                    "target_field": "order_id",
                                    "transform": None,
                                },
                                {
                                    "source_field": "order_date_str",
                                    "target_field": "order_date",
                                    "transform": "cast_date",
                                },
                            ]
                        },
                        "risk_note": "非标准日期格式字符串可能转换失败，建议配合质量规则复核",
                    },
                    ensure_ascii=False,
                ),
            ]
        )

        diag = diagnose_run(db, run=run, llm=llm, actor=str(execution_world.user_id))

        assert diag.proposal.root_cause_category == "type_mismatch"
        assert diag.patch_gate_report is not None
        assert diag.patch_gate_report["passed"] is True
        assert [item["tool"] for item in diag.tool_trace] == [
            "get_run_failure_context",
            "inspect_version_plan",
            "describe_table",
        ]
        # 诊断事件已落库
        ev = db.get(RunEvent, diag.proposal_id)
        assert ev is not None and ev.event_type == EVENT_DIAGNOSED

        # 采纳后落为全新草稿版本，原冻结版本一字不动
        applied = apply_recovery_proposal(
            db,
            run=run,
            proposal_id=diag.proposal_id,
            user_id=execution_world.user_id,
        )
        assert applied.already_applied is False
        assert applied.version_no == 2
        assert applied.parent_version_id == parent_version.id
        assert applied.gate_report["passed"] is True

        new_version = db.get(PipelineVersion, applied.version_id)
        assert new_version is not None
        assert new_version.status is VersionStatus.DRAFT
        assert new_version.source_profile_id == parent_version.source_profile_id
        assert new_version.quality_rules == parent_version.quality_rules
        assert "CAST(order_date_str AS DATE)" in new_version.config

        # 原冻结版本未被修改
        db.refresh(parent_version)
        assert parent_version.status is VersionStatus.FROZEN
        assert parent_version.etl_plan["field_mappings"][1]["transform"] is None

        # 幂等：重复采纳返回同一草稿，不建 v3
        repeat = apply_recovery_proposal(
            db,
            run=run,
            proposal_id=diag.proposal_id,
            user_id=execution_world.user_id,
        )
        assert repeat.already_applied is True
        assert repeat.version_id == applied.version_id


def test_budget_exceeded_with_quality_report_strips_plan_patch(
    session_factory, execution_world
):
    with session_factory() as db:
        run, _ = _setup_failed_run_with_profiles(db, execution_world)
        db.add(
            QualityReport(
                run_id=run.id,
                source_rows=100,
                valid_rows=40,
                rejected_rows=60,
                error_dist={"USER_NAME_REGEX": 60},
                error_table="ods_orders__shadow_v1__errors",
            )
        )
        db.commit()
        record_event(
            db,
            run,
            EVENT_BUDGET_EXCEEDED,
            message="超预算硬中断：reject_ratio 0.6 > 0.05",
            output_snapshot={"dimension": "max_reject_ratio"},
        )

        llm = FakeLLMClient(
            [
                LLMToolResponse(
                    tool_calls=(
                        ToolCall(id="q1", name="get_quality_reject_summary", arguments={}),
                    )
                ),
                json.dumps(
                    {
                        "root_cause_category": "quality_rule_too_strict",
                        "summary": "USER_NAME_REGEX 拒绝了 60/100 行导致拒绝率越界",
                        "evidence": ["QualityReport 显示 USER_NAME_REGEX 拒绝 60 行"],
                        "recommended_action": "adjust_quality_rules",
                        # 刻意让模型试图夹带补丁，验证服务端强剥离
                        "plan_patch": {"target_table": "hacked_table"},
                        "risk_note": "请核查正则编码或源数据分布后人工调整规则",
                    },
                    ensure_ascii=False,
                ),
            ]
        )

        diag = diagnose_run(db, run=run, llm=llm, actor="op-1")
        assert diag.proposal.root_cause_category == "quality_rule_too_strict"
        assert diag.proposal.plan_patch is None
        assert any("不允许携带方案补丁" in w for w in diag.warnings)

        with pytest.raises(ResourceConflict, match="不包含方案补丁"):
            apply_recovery_proposal(
                db,
                run=run,
                proposal_id=diag.proposal_id,
                user_id=execution_world.user_id,
            )


def test_infra_transient_and_hallucinated_operator_guards(session_factory, execution_world):
    with session_factory() as db:
        run, _ = _setup_failed_run_with_profiles(db, execution_world)

        # 1) 瞬时基础设施故障：不改 Plan
        llm_infra = FakeLLMClient(
            [
                json.dumps(
                    {
                        "root_cause_category": "infra_transient",
                        "summary": "SeaTunnel 集群短暂超时",
                        "evidence": ["HTTP timeout"],
                        "recommended_action": "retry_after_infra_recovery",
                        "plan_patch": None,
                        "risk_note": "确认集群健康后重新提交运行",
                    },
                    ensure_ascii=False,
                )
            ]
        )
        diag_infra = diagnose_run(db, run=run, llm=llm_infra, actor="op-1")
        assert diag_infra.proposal.root_cause_category == "infra_transient"
        assert diag_infra.proposal.plan_patch is None

        # 2) 模型在补丁里夹带未注册算子：被安全边界剥离
        llm_hallucinated = FakeLLMClient(
            [
                json.dumps(
                    {
                        "root_cause_category": "operator_config",
                        "summary": "改用 Kafka",
                        "evidence": [],
                        "recommended_action": "patch_plan",
                        "plan_patch": {
                            "steps": [
                                {
                                    "step_id": "src",
                                    "operator_id": "seatunnel.source.Kafka",
                                    "role": "source",
                                    "attributes": {},
                                }
                            ]
                        },
                        "risk_note": "",
                    },
                    ensure_ascii=False,
                )
            ]
        )
        diag_bad = diagnose_run(db, run=run, llm=llm_hallucinated, actor="op-1")
        assert diag_bad.proposal.plan_patch is None
        assert any("未注册的算子" in w for w in diag_bad.warnings)


def test_non_failed_run_cannot_be_diagnosed(session_factory, execution_world):
    with session_factory() as db:
        run = db.get(ExecutionRun, execution_world.run_id)
        assert run.status is ExecutionRunStatus.PENDING
        with pytest.raises(ResourceConflict, match="仅失败或已取消"):
            diagnose_run(db, run=run, llm=FakeLLMClient([]), actor="op-1")


def test_recovery_endpoints_enforce_rbac(
    client: TestClient, session_factory, register_user, execution_world, monkeypatch
):
    from app.api.routes import runs as runs_route

    def _headers(email: str, role: UserRole) -> dict[str, str]:
        user = register_user(email)
        with session_factory() as db:
            db.add(
                Membership(
                    user_id=uuid.UUID(user["id"]),
                    project_id=execution_world.project_id,
                    role=role,
                )
            )
            db.commit()
        resp = client.post("/api/v1/auth/login", json={"email": email, "password": "Passw0rd!"})
        assert resp.status_code == 200, resp.text
        return {"Authorization": f"Bearer {resp.json()['access_token']}"}

    maker_h = _headers("maker.rec@example.com", UserRole.MAKER)
    op_h = _headers("op.rec@example.com", UserRole.OPERATOR)
    auditor_h = _headers("aud.rec@example.com", UserRole.AUDITOR)

    with session_factory() as db:
        _setup_failed_run_with_profiles(db, execution_world)

    patch_json = json.dumps(
        {
            "root_cause_category": "type_mismatch",
            "summary": "补充 cast_date",
            "evidence": ["目标列为 DATE"],
            "recommended_action": "patch_plan",
            "plan_patch": {
                "field_mappings": [
                    {"source_field": "order_id", "target_field": "order_id", "transform": None},
                    {
                        "source_field": "order_date_str",
                        "target_field": "order_date",
                        "transform": "cast_date",
                    },
                ]
            },
            "risk_note": "低风险",
        },
        ensure_ascii=False,
    )

    # 审计员无权触发诊断
    monkeypatch.setattr(runs_route, "get_llm_client", lambda: FakeLLMClient([patch_json]))
    r_aud = client.post(f"/api/v1/runs/{execution_world.run_id}/diagnose", headers=auditor_h)
    assert r_aud.status_code == 403

    # 操作员可以触发只读诊断，但不能采纳修改 Pipeline（PRD 第 2 章）
    monkeypatch.setattr(runs_route, "get_llm_client", lambda: FakeLLMClient([patch_json]))
    r_diag = client.post(f"/api/v1/runs/{execution_world.run_id}/diagnose", headers=op_h)
    assert r_diag.status_code == 200, r_diag.text
    proposal_id = r_diag.json()["proposal_id"]

    r_op_apply = client.post(
        f"/api/v1/runs/{execution_world.run_id}/recovery-proposals/{proposal_id}/apply",
        headers=op_h,
    )
    assert r_op_apply.status_code == 403

    # 工程师（MAKER）可以采纳生成新草稿版本
    r_maker_apply = client.post(
        f"/api/v1/runs/{execution_world.run_id}/recovery-proposals/{proposal_id}/apply",
        headers=maker_h,
    )
    assert r_maker_apply.status_code == 200, r_maker_apply.text
    assert r_maker_apply.json()["version_no"] == 2
    assert r_maker_apply.json()["gate_report"]["passed"] is True
