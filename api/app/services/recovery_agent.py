"""执行故障诊断与恢复 Agent（v2.0 P2）。

职责边界（与安全内核的分工）：

  - **诊断是只读的**：Agent 只能调 Tier 1 只读工具读取运行事件、质量报告、
    冻结版本与绑定 Schema；它不持有能力令牌，也看不到 Tier 2 副作用工具。
  - **修复是提案，不是动作**：提案随 ``run.diagnosed`` 事件落库（事件表只增不改，
    诊断结论因此与当时的证据一起冻结）；采纳时只生成**新的草稿版本**，
    原冻结版本一字不动，新草稿仍须重走 M5 门禁冻结与 M6 双维审批。
  - **不新建表**：提案持久化复用 ``run_events``。是否升格为独立的
    ``recovery_proposals`` 表属于数据模型决策，留待 DBA 评审（见升级方案 §3.5）。
"""

import logging
import uuid
from dataclasses import dataclass
from typing import Any, Literal

from pydantic import BaseModel, Field, ValidationError
from sqlalchemy import select
from sqlalchemy.orm import Session

from app.core.errors import ModelOutputInvalid, ResourceConflict, ResourceNotFound
from app.models.datasource import Datasource, MetadataProfile
from app.models.execution import ExecutionRun, ExecutionRunStatus, RunEvent
from app.models.version import PipelineVersion
from app.registry.catalog import get_operator
from app.services.agent_tools import (
    DEFAULT_MAX_TOOL_CALLS,
    AgentToolRegistry,
    ReadOnlyToolSpec,
    build_discovery_registry,
    run_react_json_loop,
)
from app.services.config_renderer import render_seatunnel_config
from app.services.endpoint_context import EndpointContext
from app.services.execution import record_event
from app.services.gate import run_gate
from app.services.llm import LLMClient
from app.services.prompts import build_recovery_messages
from app.services.versioning import create_draft

logger = logging.getLogger(__name__)

EVENT_DIAGNOSED = "run.diagnosed"
EVENT_RECOVERY_APPLIED = "run.recovery_applied"

# 允许诊断的终态：成功的运行没有可诊断的故障，运行中的还没有结论。
_DIAGNOSABLE = (ExecutionRunStatus.FAILED, ExecutionRunStatus.CANCELLED)

RootCause = Literal[
    "type_mismatch",
    "mapping_error",
    "operator_config",
    "quality_rule_too_strict",
    "source_data_drift",
    "budget_limit",
    "infra_transient",
    "unknown",
]
RecommendedAction = Literal[
    "patch_plan",
    "adjust_quality_rules",
    "adjust_budget",
    "fix_source_data",
    "retry_after_infra_recovery",
    "manual_investigation",
]
# 只有这些根因允许携带方案补丁；其余一律只给文字建议（见提示词铁律 4/5）。
_PATCHABLE_CAUSES = frozenset({"type_mismatch", "mapping_error", "operator_config"})


# --------------------------------------------------------------------------
# 提案契约（模型输出位于信任边界之外，必须在这里严格收窄）
# --------------------------------------------------------------------------


class PlanPatch(BaseModel):
    source_table: str | None = Field(default=None, max_length=128)
    target_table: str | None = Field(default=None, max_length=128)
    steps: list[dict[str, Any]] | None = None
    field_mappings: list[dict[str, Any]] | None = None

    def is_empty(self) -> bool:
        return not any(
            value is not None
            for value in (self.source_table, self.target_table, self.steps, self.field_mappings)
        )


class RecoveryProposal(BaseModel):
    root_cause_category: RootCause = "unknown"
    summary: str = Field(default="", max_length=500)
    evidence: list[str] = Field(default_factory=list)
    recommended_action: RecommendedAction = "manual_investigation"
    plan_patch: PlanPatch | None = None
    risk_note: str = Field(default="", max_length=500)


@dataclass(frozen=True)
class DiagnosisResult:
    proposal_id: uuid.UUID
    run_id: uuid.UUID
    proposal: RecoveryProposal
    patch_gate_report: dict[str, Any] | None
    tool_trace: list[dict[str, Any]]
    warnings: list[str]


@dataclass(frozen=True)
class ApplyResult:
    proposal_id: uuid.UUID
    version_id: uuid.UUID
    version_no: int
    parent_version_id: uuid.UUID
    gate_report: dict[str, Any]
    already_applied: bool


# --------------------------------------------------------------------------
# 上下文还原
# --------------------------------------------------------------------------


def _endpoint_from_profile(db: Session, profile_id: uuid.UUID | None) -> EndpointContext | None:
    if profile_id is None:
        return None
    profile = db.get(MetadataProfile, profile_id)
    if profile is None:
        return None
    datasource = db.get(Datasource, profile.datasource_id)
    if datasource is None:
        return None
    return EndpointContext(
        datasource_id=str(datasource.id),
        name=datasource.name,
        type=datasource.type.value,
        config=datasource.config or {},
        tables=(profile.schema_json or {}).get("tables") or [],
        profile_id=str(profile.id),
    )


def _placeholder_endpoint(plan: dict[str, Any], side: str) -> EndpointContext:
    """版本没有绑定探查记录时的空上下文：工具会如实返回「表不存在」，不编造 Schema。"""
    return EndpointContext(
        datasource_id=str(plan.get(f"{side}_datasource_id") or ""),
        name=f"{side}（未绑定探查记录）",
        type="unknown",
    )


def _load_context(
    db: Session, run: ExecutionRun
) -> tuple[PipelineVersion, EndpointContext | None, EndpointContext | None]:
    version = db.get(PipelineVersion, run.version_id)
    if version is None:
        raise ResourceNotFound("运行对应的版本不存在")
    source = _endpoint_from_profile(db, version.source_profile_id)
    target = _endpoint_from_profile(db, version.target_profile_id)
    return version, source, target


# --------------------------------------------------------------------------
# 只读诊断工具
# --------------------------------------------------------------------------


class _NoArgs(BaseModel):
    pass


class _EventsArgs(BaseModel):
    limit: int = Field(default=20, ge=1, le=50, description="最多返回最近多少条运行事件")


def build_recovery_registry(
    db: Session,
    run: ExecutionRun,
    version: PipelineVersion,
    source: EndpointContext,
    target: EndpointContext,
) -> AgentToolRegistry:
    """在探查工具集之上追加绑定到本次运行的只读诊断工具。

    运行 id 由服务端闭包绑定，**不作为工具参数暴露**——模型无法借工具参数去读
    其他项目、其他运行的数据，租户隔离不依赖模型自觉。
    """
    registry = build_discovery_registry(source, target)

    def _failure_context(_args: _EventsArgs) -> dict[str, Any]:
        events = list(
            db.scalars(
                select(RunEvent)
                .where(RunEvent.run_id == run.id)
                .order_by(RunEvent.created_at.desc())
                .limit(_args.limit)
            )
        )
        return {
            "status": run.status.value,
            "error": run.error,
            "read_rows": run.read_rows,
            "written_bytes": run.written_bytes,
            "rejected_rows": run.rejected_rows,
            "published": run.published_at is not None,
            # 事件快照在写入时已过脱敏（execution.record_event），这里原样转交
            "events": [
                {
                    "type": event.event_type,
                    "message": event.message,
                    "output_snapshot": event.output_snapshot,
                    "metrics": event.metrics,
                }
                for event in reversed(events)
                if event.event_type not in (EVENT_DIAGNOSED, EVENT_RECOVERY_APPLIED)
            ],
        }

    def _quality_summary(_args: _NoArgs) -> dict[str, Any]:
        report = run.quality_report
        if report is None:
            return {"has_report": False, "hint": "该运行未声明质量规则或尚未产出质量报告"}
        # 只给计数与错误码分布，不给错误表里的任何行内容
        return {
            "has_report": True,
            "source_rows": report.source_rows,
            "valid_rows": report.valid_rows,
            "rejected_rows": report.rejected_rows,
            "error_dist": report.error_dist,
        }

    def _version_plan(_args: _NoArgs) -> dict[str, Any]:
        plan = version.etl_plan or {}
        return {
            "version_no": version.version_no,
            "status": version.status.value,
            "source_table": plan.get("source_table"),
            "target_table": plan.get("target_table"),
            "steps": plan.get("steps") or [],
            "field_mappings": plan.get("field_mappings") or [],
            "quality_rules": version.quality_rules or [],
        }

    registry.register(
        ReadOnlyToolSpec(
            name="get_run_failure_context",
            description="读取本次失败运行的终态、错误信息、度量与最近运行事件时间线（已脱敏）",
            args_model=_EventsArgs,
            handler=_failure_context,
        )
    )
    registry.register(
        ReadOnlyToolSpec(
            name="get_quality_reject_summary",
            description="读取本次运行质量报告的行数统计与按错误码的拒绝分布（不含行内容）",
            args_model=_NoArgs,
            handler=_quality_summary,
        )
    )
    registry.register(
        ReadOnlyToolSpec(
            name="inspect_version_plan",
            description="读取本次运行所执行的冻结版本方案：算子链、字段映射与质量规则",
            args_model=_NoArgs,
            handler=_version_plan,
        )
    )
    return registry


# --------------------------------------------------------------------------
# 补丁应用与确定性校验
# --------------------------------------------------------------------------


def _apply_patch(base_plan: dict[str, Any], patch: PlanPatch) -> dict[str, Any]:
    """把补丁合并进方案副本；注册表外的算子直接拒绝，数据源绑定不可被补丁改写。"""
    # 延迟导入避免与 orchestrator 的模块级依赖成环
    from app.services.orchestrator import _normalize_mappings, _normalize_steps

    plan = dict(base_plan)
    if patch.source_table:
        plan["source_table"] = patch.source_table.strip()
    if patch.target_table:
        plan["target_table"] = patch.target_table.strip()
    if patch.steps is not None:
        steps = _normalize_steps(patch.steps)
        unknown = [s["operator_id"] for s in steps if get_operator(s["operator_id"]) is None]
        if unknown:
            raise ResourceConflict(f"修复提案包含未注册的算子：{'、'.join(unknown)}")
        if not steps:
            raise ResourceConflict("修复提案的算子链为空")
        plan["steps"] = steps
    if patch.field_mappings is not None:
        plan["field_mappings"] = _normalize_mappings(patch.field_mappings)
    # 质量规则由工程师声明、随版本独立保存（FR-32），补丁无权触碰
    plan["quality_rules"] = list(base_plan.get("quality_rules") or [])
    return plan


def _gate_patched_plan(
    plan: dict[str, Any],
    source: EndpointContext | None,
    target: EndpointContext | None,
    *,
    run_label: str,
) -> tuple[str, dict[str, Any]]:
    """渲染配置并跑确定性门禁。渲染失败同样作为一项失败检查返回。"""
    try:
        config = render_seatunnel_config(
            plan=plan,
            source=source or _placeholder_endpoint(plan, "source"),
            target=target or _placeholder_endpoint(plan, "target"),
            run_id=run_label,
        )
    except ModelOutputInvalid as exc:
        return "", {
            "passed": False,
            "checks": [
                {"name": "配置渲染", "status": "failed", "message": exc.message, "details": []}
            ],
        }
    report = run_gate(plan=plan, config=config, source=source, target=target, strict=False)
    return config, report.to_dict()


# --------------------------------------------------------------------------
# 入口：诊断
# --------------------------------------------------------------------------


def _run_summary(run: ExecutionRun, version: PipelineVersion) -> str:
    plan = version.etl_plan or {}
    return "\n".join(
        [
            f"运行状态：{run.status.value}",
            f"版本：v{version.version_no}",
            f"源表：{plan.get('source_table') or '(未知)'}",
            f"目标表：{plan.get('target_table') or '(未知)'}",
            f"读取行数：{run.read_rows}，拒绝行数：{run.rejected_rows}",
            "错误信息请调用 get_run_failure_context 获取。",
        ]
    )


def diagnose_run(
    db: Session,
    *,
    run: ExecutionRun,
    llm: LLMClient,
    actor: str,
    max_tool_calls: int = DEFAULT_MAX_TOOL_CALLS,
) -> DiagnosisResult:
    """对一次失败运行做只读诊断，产出可审查的恢复提案并落入事件时间线。"""
    if run.status not in _DIAGNOSABLE:
        raise ResourceConflict(f"运行状态为 {run.status.value}，仅失败或已取消的运行可诊断")

    version, source, target = _load_context(db, run)
    plan = version.etl_plan or {}
    registry = build_recovery_registry(
        db,
        run,
        version,
        source or _placeholder_endpoint(plan, "source"),
        target or _placeholder_endpoint(plan, "target"),
    )

    react = run_react_json_loop(
        llm=llm,
        initial_messages=build_recovery_messages(run_summary=_run_summary(run, version)),
        registry=registry,
        max_tool_calls=max_tool_calls,
    )

    warnings: list[str] = []
    try:
        proposal = RecoveryProposal.model_validate(react.parsed)
    except ValidationError as exc:
        logger.warning("诊断输出不符合契约 run=%s err=%s", run.id, exc)
        raise ModelOutputInvalid("诊断结果不符合结构化契约，已拒绝") from exc

    # 服务端强制铁律 4/5：不可修补的根因一律剥离补丁，不信任模型自觉
    if proposal.plan_patch is not None and (
        proposal.root_cause_category not in _PATCHABLE_CAUSES or proposal.plan_patch.is_empty()
    ):
        warnings.append(
            f"根因 {proposal.root_cause_category} 不允许携带方案补丁，已剥离，仅保留文字建议"
        )
        proposal = proposal.model_copy(update={"plan_patch": None})
    if react.exhausted:
        warnings.append(f"诊断工具调用已达上限（{max_tool_calls} 次），结论可能不完整")

    patch_gate: dict[str, Any] | None = None
    if proposal.plan_patch is not None:
        try:
            patched = _apply_patch(plan, proposal.plan_patch)
            _, patch_gate = _gate_patched_plan(patched, source, target, run_label=str(run.id))
        except ResourceConflict as exc:
            warnings.append(f"补丁未通过安全校验，已剥离：{exc.message}")
            proposal = proposal.model_copy(update={"plan_patch": None})

    event = record_event(
        db,
        run,
        EVENT_DIAGNOSED,
        message=f"AI 故障诊断：{proposal.summary or proposal.root_cause_category}",
        input_snapshot={"actor": actor},
        output_snapshot={
            "proposal": proposal.model_dump(mode="json"),
            "patch_gate_report": patch_gate,
            "tool_trace": react.tool_trace,
            "warnings": warnings,
        },
    )
    return DiagnosisResult(
        proposal_id=event.id,
        run_id=run.id,
        proposal=proposal,
        patch_gate_report=patch_gate,
        tool_trace=react.tool_trace,
        warnings=warnings,
    )


# --------------------------------------------------------------------------
# 入口：采纳
# --------------------------------------------------------------------------


def _find_applied(db: Session, run: ExecutionRun, proposal_id: uuid.UUID) -> RunEvent | None:
    for event in db.scalars(
        select(RunEvent).where(
            RunEvent.run_id == run.id, RunEvent.event_type == EVENT_RECOVERY_APPLIED
        )
    ):
        if (event.output_snapshot or {}).get("proposal_id") == str(proposal_id):
            return event
    return None


def apply_recovery_proposal(
    db: Session,
    *,
    run: ExecutionRun,
    proposal_id: uuid.UUID,
    user_id: uuid.UUID,
) -> ApplyResult:
    """把一条诊断提案的补丁落成**新的草稿版本**（原冻结版本不动）。

    幂等：同一提案重复采纳返回第一次生成的草稿。补丁过不了确定性门禁时拒绝采纳——
    明知过不了冻结的草稿只会成为审批队列里的噪音。
    """
    event = db.get(RunEvent, proposal_id)
    if event is None or event.run_id != run.id or event.event_type != EVENT_DIAGNOSED:
        raise ResourceNotFound("诊断提案不存在")

    existing = _find_applied(db, run, proposal_id)
    if existing is not None:
        snap = existing.output_snapshot or {}
        version = db.get(PipelineVersion, uuid.UUID(snap["version_id"]))
        if version is not None:
            return ApplyResult(
                proposal_id=proposal_id,
                version_id=version.id,
                version_no=version.version_no,
                parent_version_id=run.version_id,
                gate_report=snap.get("gate_report") or {},
                already_applied=True,
            )

    proposal = RecoveryProposal.model_validate(
        (event.output_snapshot or {}).get("proposal") or {}
    )
    if proposal.plan_patch is None:
        raise ResourceConflict("该提案不包含方案补丁，只能按文字建议人工处理")

    parent, source, target = _load_context(db, run)
    patched = _apply_patch(parent.etl_plan or {}, proposal.plan_patch)
    config, gate_report = _gate_patched_plan(patched, source, target, run_label=str(run.id))
    if not gate_report.get("passed"):
        failed = [
            c.get("name")
            for c in gate_report.get("checks", [])
            if c.get("status") == "failed"
        ]
        raise ResourceConflict(
            f"修复补丁未通过确定性门禁（{'、'.join(str(n) for n in failed)}），拒绝生成草稿"
        )

    draft = create_draft(
        db,
        project_id=run.project_id,
        run_id=None,
        created_by=user_id,
        plan=patched,
        config=config,
        quality_rules=list(parent.quality_rules or []),
        source_profile_id=parent.source_profile_id,
        target_profile_id=parent.target_profile_id,
    )
    record_event(
        db,
        run,
        EVENT_RECOVERY_APPLIED,
        message=f"已采纳 AI 修复提案，生成草稿版本 v{draft.version_no}（待门禁冻结与双维审批）",
        input_snapshot={"actor": str(user_id)},
        output_snapshot={
            "proposal_id": str(proposal_id),
            "version_id": str(draft.id),
            "parent_version_id": str(parent.id),
            "gate_report": gate_report,
        },
    )
    return ApplyResult(
        proposal_id=proposal_id,
        version_id=draft.id,
        version_no=draft.version_no,
        parent_version_id=parent.id,
        gate_report=gate_report,
        already_applied=False,
    )
