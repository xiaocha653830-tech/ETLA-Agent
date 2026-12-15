"""ETLA Unified Orchestrator：统一意图路由、跨引擎任务编排、状态持久化与对账（ETLA P1）。

职责边界：
  1. 统一理解用户意图（analysis / migration / hybrid），调度 Analysis Engine 与 ETL Engine；
  2. 不重复实现双引擎内部业务逻辑（只读安全网关、NL2SQL、语义检索、门禁与渲染均委托原引擎）；
  3. 通过明确的结构化 ``analysis_evidence`` 对象传递跨引擎证据；
  4. Analysis 结论只能作为迁移规划的只读证据，绝不直接触发任何数据写入；
  5. 所有写入操作必须继续经过 ETL 原有冻结、Gate、双维 Approval、ToolBroker 与受管执行链路。
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Literal

from sqlalchemy.orm import Session

from app.api.deps import ensure_role, require_project_member
from app.api.routes import analysis as analysis_route
from app.api.routes import pipelines as pipelines_route
from app.api.routes.datasources import authorized_datasource
from app.core.errors import AppError, ResourceConflict, ResourceNotFound
from app.models.analysis import AnalysisQuery, AnalysisQueryStatus, AnalysisSession
from app.models.etla_task import EtlaTask, EtlaTaskMode, EtlaTaskStatus
from app.models.execution import ExecutionRun, ExecutionRunStatus
from app.models.identity import User, UserRole
from app.models.version import PipelineVersion
from app.schemas.orchestrator import (
    ConfirmHybridMigrationRequest,
    CreateEtlaTaskRequest,
    ReconcileHybridTaskRequest,
)
from app.schemas.pipeline import AnalysisEvidenceContext, GenerateRequest
from app.services.analysis.engine import run_analysis_query
from app.services.audit import (
    EVENT_ORCHESTRATOR_MIGRATION_CONFIRMED,
    EVENT_ORCHESTRATOR_RECONCILED,
    EVENT_ORCHESTRATOR_TASK_CREATED,
    EVENT_ORCHESTRATOR_TASK_FAILED,
    record_audit,
)

EtlaIntent = Literal["analysis", "migration", "hybrid"]

_MIGRATION_SIGNALS = (
    "同步",
    "迁移",
    "导入",
    "写入",
    "抽取",
    "清洗",
    "入仓",
    "etl",
    "seatunnel",
    "doris",
    "cdc",
    "重命名",
    "映射",
    "脱敏",
)

_ANALYSIS_SIGNALS = (
    "多少",
    "总额",
    "总计",
    "统计",
    "趋势",
    "同比",
    "环比",
    "分布",
    "排名",
    "top",
    "平均",
    "占比",
    "查询",
    "分析",
    "查看",
    "汇总",
    "质量",
    "评估",
    "对账",
)


@dataclass(frozen=True)
class IntentDecision:
    intent: EtlaIntent
    reason: str
    suggested_route: str


def classify_etla_intent(text: str) -> IntentDecision:
    """根据用户自然语言诉求判定进入分析引擎、迁移引擎或先分析后迁移。"""
    lower = (text or "").strip().lower()
    has_migration = any(kw in lower for kw in _MIGRATION_SIGNALS)
    has_analysis = any(kw in lower for kw in _ANALYSIS_SIGNALS)

    if has_migration and has_analysis:
        return IntentDecision(
            intent="hybrid",
            reason="同时包含数据分析与数据迁移诉求，先只读分析源端证据，用户确认后再进入受管迁移规划",
            suggested_route="/analysis",
        )
    if has_migration:
        return IntentDecision(
            intent="migration",
            reason="命中数据同步/迁移/清洗诉求，路由至 ETL 迁移引擎",
            suggested_route="/studio",
        )
    return IntentDecision(
        intent="analysis",
        reason="命中只读查数/统计/趋势诉求，路由至 Analysis 智能分析引擎",
        suggested_route="/analysis",
    )


def _append_step(
    task: EtlaTask, step: str, status: str, detail: dict[str, Any] | None = None
) -> None:
    log = list(task.step_log or [])
    log.append(
        {
            "step": step,
            "status": status,
            "at": datetime.now(UTC).isoformat(),
            "detail": detail or {},
        }
    )
    task.step_log = log


def _build_evidence_from_query(query: AnalysisQuery) -> dict[str, Any]:
    return {
        "session_id": str(query.session_id),
        "query_id": str(query.id),
        "datasource_id": str(query.datasource_id),
        "profile_id": str(query.profile_id) if query.profile_id else None,
        "question": query.question,
        "status": query.status.value,
        "generated_sql": query.generated_sql,
        "sql_sha256": query.sql_sha256,
        "row_count": query.row_count,
        "stats": query.stats,
        "insight_summary": query.insight_summary,
        "masked_columns": list(query.masked_columns or []),
    }


def _execute_analysis_step(
    db: Session,
    *,
    project_id: uuid.UUID,
    datasource_id: uuid.UUID,
    question: str,
    title: str,
    user: User,
) -> tuple[AnalysisSession, AnalysisQuery]:
    """委托 Analysis Engine 执行一次受控只读分析（复用全部 P0 安全边界）。"""
    datasource, _ = authorized_datasource(db, datasource_id, user)
    if datasource.project_id != project_id:
        raise ResourceNotFound("数据源不属于当前项目")
    profile = analysis_route._require_valid_profile(db, datasource.id)

    session = AnalysisSession(
        project_id=project_id,
        datasource_id=datasource.id,
        profile_id=profile.id,
        created_by=user.id,
        title=title[:200],
    )
    db.add(session)
    db.commit()
    db.refresh(session)

    ds_verified, endpoint = analysis_route._revalidate_analysis_context(db, session, user)
    dw_engine = analysis_route.open_readonly_engine(ds_verified)
    try:
        query = run_analysis_query(
            db,
            session=session,
            question=question,
            endpoint=endpoint,
            dw_engine=dw_engine,
            llm=analysis_route.get_llm_client(),
            actor=f"user:{user.id}",
            user_id=user.id,
        )
    finally:
        dw_engine.dispose()
    return session, query


def _compute_reconciliation(
    source_evidence: dict[str, Any] | None, target_query: AnalysisQuery
) -> dict[str, Any]:
    """基于源端与目标端确定性统计指标执行迁移前后对账。"""
    src_rows = int((source_evidence or {}).get("row_count") or 0)
    tgt_rows = int(target_query.row_count or 0)
    src_num = ((source_evidence or {}).get("stats") or {}).get("numeric") or {}
    tgt_num = (target_query.stats or {}).get("numeric") or {}

    metric_diffs: dict[str, dict[str, Any]] = {}
    all_consistent = src_rows == tgt_rows
    for col in sorted(set(src_num.keys()) & set(tgt_num.keys())):
        s_sum = float(src_num[col].get("sum", 0.0))
        t_sum = float(tgt_num[col].get("sum", 0.0))
        delta = round(t_sum - s_sum, 4)
        matched = abs(delta) < 1e-4
        if not matched:
            all_consistent = False
        metric_diffs[col] = {
            "source_sum": s_sum,
            "target_sum": t_sum,
            "delta": delta,
            "matched": matched,
        }

    return {
        "source_row_count": src_rows,
        "target_row_count": tgt_rows,
        "row_count_delta": tgt_rows - src_rows,
        "row_count_matched": src_rows == tgt_rows,
        "metric_diffs": metric_diffs,
        "consistent": all_consistent,
        "target_query_id": str(target_query.id),
        "target_insight": target_query.insight_summary,
    }


def create_and_dispatch_task(
    db: Session, *, payload: CreateEtlaTaskRequest, user: User
) -> EtlaTask:
    """统一业务调度入口：按 analysis / migration / hybrid 调度双引擎。"""
    membership = require_project_member(payload.project_id, user, db)

    if payload.mode == "auto":
        decision = classify_etla_intent(payload.user_prompt)
        resolved_intent: EtlaIntent = decision.intent
        intent_reason = decision.reason
    else:
        resolved_intent = payload.mode
        intent_reason = f"用户显式指定执行模式：{payload.mode}"

    if resolved_intent == "migration":
        ensure_role(membership, UserRole.MAKER)

    task = EtlaTask(
        project_id=payload.project_id,
        created_by=user.id,
        requested_mode=EtlaTaskMode(payload.mode),
        resolved_intent=resolved_intent,
        intent_reason=intent_reason,
        status=EtlaTaskStatus.CREATED,
        user_prompt=payload.user_prompt.strip(),
        source_datasource_id=payload.source_datasource_id,
        target_datasource_id=payload.target_datasource_id,
        step_log=[],
    )
    db.add(task)
    record_audit(
        db,
        event_type=EVENT_ORCHESTRATOR_TASK_CREATED,
        actor=f"user:{user.id}",
        project_id=payload.project_id,
        payload={
            "task_id": str(task.id),
            "requested_mode": payload.mode,
            "resolved_intent": resolved_intent,
            "source_datasource_id": (
                str(payload.source_datasource_id) if payload.source_datasource_id else None
            ),
            "target_datasource_id": (
                str(payload.target_datasource_id) if payload.target_datasource_id else None
            ),
        },
    )
    db.commit()
    db.refresh(task)

    try:
        if resolved_intent == "analysis":
            if payload.source_datasource_id is None:
                raise ResourceConflict("Analysis 模式必须指定 source_datasource_id")
            task.status = EtlaTaskStatus.ANALYZING_SOURCE
            db.commit()
            session, query = _execute_analysis_step(
                db,
                project_id=payload.project_id,
                datasource_id=payload.source_datasource_id,
                question=payload.analysis_question or payload.user_prompt,
                title=f"Orchestrator 分析：{payload.user_prompt[:40]}",
                user=user,
            )
            task.analysis_session_id = session.id
            task.pre_analysis_query_id = query.id
            task.analysis_evidence = _build_evidence_from_query(query)
            if query.status is AnalysisQueryStatus.SUCCEEDED:
                task.status = EtlaTaskStatus.SUCCEEDED
                _append_step(task, "analysis", "succeeded", {"query_id": str(query.id)})
            else:
                task.status = EtlaTaskStatus.FAILED
                task.error = query.error or f"分析查询未成功（{query.status.value}）"
                _append_step(task, "analysis", "failed", {"error": task.error})
            db.commit()
            db.refresh(task)
            return task

        if resolved_intent == "migration":
            if payload.source_datasource_id is None or payload.target_datasource_id is None:
                raise ResourceConflict(
                    "Migration 模式必须同时指定 source_datasource_id 与 target_datasource_id"
                )
            task.status = EtlaTaskStatus.PLANNING_MIGRATION
            db.commit()
            gen = pipelines_route.generate(
                GenerateRequest(
                    project_id=payload.project_id,
                    requirement=payload.user_prompt,
                    source_datasource_id=payload.source_datasource_id,
                    target_datasource_id=payload.target_datasource_id,
                ),
                user=user,
                db=db,
            )
            task.pipeline_run_id = gen.run_id
            task.confirmed_requirement = payload.user_prompt
            task.status = (
                EtlaTaskStatus.AWAITING_EXECUTION
                if gen.status.value in ("succeeded", "interrupted")
                else EtlaTaskStatus.FAILED
            )
            if task.status is EtlaTaskStatus.FAILED:
                task.error = gen.error or gen.unsupported_reason or "迁移方案生成失败"
            _append_step(
                task,
                "migration_plan",
                gen.status.value,
                {"pipeline_run_id": str(gen.run_id)},
            )
            db.commit()
            db.refresh(task)
            return task

        # Hybrid 阶段 1：先用 Analysis Engine 分析源端数据质量/口径，等待用户确认后再进入 ETL 规划
        if payload.source_datasource_id is None:
            raise ResourceConflict("Hybrid 模式必须指定 source_datasource_id 以执行源端只读分析")
        task.status = EtlaTaskStatus.ANALYZING_SOURCE
        db.commit()
        session, query = _execute_analysis_step(
            db,
            project_id=payload.project_id,
            datasource_id=payload.source_datasource_id,
            question=payload.analysis_question or payload.user_prompt,
            title=f"Hybrid 源端评估：{payload.user_prompt[:40]}",
            user=user,
        )
        task.analysis_session_id = session.id
        task.pre_analysis_query_id = query.id
        task.analysis_evidence = _build_evidence_from_query(query)
        if query.status is AnalysisQueryStatus.SUCCEEDED:
            task.status = EtlaTaskStatus.AWAITING_CONFIRMATION
            _append_step(
                task,
                "hybrid_pre_analysis",
                "succeeded",
                {"session_id": str(session.id), "query_id": str(query.id)},
            )
        else:
            task.status = EtlaTaskStatus.FAILED
            task.error = query.error or f"源端分析未成功（{query.status.value}）"
            _append_step(task, "hybrid_pre_analysis", "failed", {"error": task.error})
        db.commit()
        db.refresh(task)
        return task
    except Exception as exc:
        task.status = EtlaTaskStatus.FAILED
        task.error = exc.message[:512] if isinstance(exc, AppError) else str(exc)[:512]
        _append_step(task, "dispatch", "failed", {"error": task.error})
        record_audit(
            db,
            event_type=EVENT_ORCHESTRATOR_TASK_FAILED,
            actor=f"user:{user.id}",
            project_id=payload.project_id,
            payload={"task_id": str(task.id), "error": task.error},
        )
        db.commit()
        raise


def _require_succeeded_pre_analysis(db: Session, task: EtlaTask) -> AnalysisQuery:
    """强制确认 Hybrid 前置 Analysis Query 已真实成功，禁止绕过。"""
    if task.pre_analysis_query_id is None:
        raise ResourceConflict("前置 Analysis 分析尚未执行，不允许进入迁移规划")
    query = db.get(AnalysisQuery, task.pre_analysis_query_id)
    if query is None or query.project_id != task.project_id:
        raise ResourceConflict("前置 Analysis 分析记录不存在或不属于当前项目，不允许进入迁移规划")
    if query.status is not AnalysisQueryStatus.SUCCEEDED:
        raise ResourceConflict(
            f"前置 Analysis 分析状态为 {query.status.value}（未成功），不允许进入迁移规划"
        )
    return query


def _require_succeeded_execution_run(
    db: Session, task: EtlaTask, requested_run_id: uuid.UUID | None
) -> ExecutionRun:
    """强制确认 Hybrid 迁移已由真实 ExecutionRun 成功执行，禁止空对账或跨流程伪造。"""
    if task.pipeline_run_id is None:
        raise ResourceConflict("当前任务尚未完成迁移规划，不允许进入迁移后对账")

    exec_run_id = requested_run_id or task.execution_run_id
    if exec_run_id is None:
        raise ResourceConflict("迁移后对账必须关联真实执行的 ExecutionRun（execution_run_id）")

    exec_run = db.get(ExecutionRun, exec_run_id)
    if exec_run is None or exec_run.project_id != task.project_id:
        raise ResourceNotFound("关联的执行记录不存在或不属于当前项目")

    version = db.get(PipelineVersion, exec_run.version_id)
    if version is None or version.run_id != task.pipeline_run_id:
        raise ResourceConflict("关联的 ExecutionRun 不属于当前任务的迁移流程，拒绝对账")

    if exec_run.status is not ExecutionRunStatus.SUCCEEDED:
        raise ResourceConflict(
            f"关联的 ExecutionRun 当前状态为 {exec_run.status.value}，"
            "仅执行成功（succeeded）的迁移才允许进入对账"
        )
    return exec_run


def confirm_hybrid_migration(
    db: Session,
    *,
    task: EtlaTask,
    payload: ConfirmHybridMigrationRequest,
    user: User,
) -> EtlaTask:
    """Hybrid 阶段 2：用户确认/修改迁移需求后，将 Analysis 证据注入 ETL Engine 生成 Plan。

    绝不绕过前置 Analysis 成功校验，也不绕过原有冻结、Gate、双维 Approval、ToolBroker 与执行链路。
    """
    membership = require_project_member(task.project_id, user, db)
    ensure_role(membership, UserRole.MAKER)

    if task.resolved_intent != "hybrid":
        raise ResourceConflict("仅 hybrid 任务支持确认迁移规划阶段")
    if task.status not in (EtlaTaskStatus.AWAITING_CONFIRMATION, EtlaTaskStatus.FAILED):
        raise ResourceConflict(f"任务当前状态为 {task.status.value}，无法确认迁移规划")

    # 硬门禁：前置 Analysis 必须真实成功，防止失败或被拦截的分析结果绕过进入迁移规划
    _require_succeeded_pre_analysis(db, task)

    target_ds_id = payload.target_datasource_id or task.target_datasource_id
    if task.source_datasource_id is None or target_ds_id is None:
        raise ResourceConflict("确认迁移规划必须具备 source_datasource_id 与 target_datasource_id")

    task.target_datasource_id = target_ds_id
    requirement = (payload.requirement or task.user_prompt).strip()
    task.confirmed_requirement = requirement
    task.status = EtlaTaskStatus.PLANNING_MIGRATION
    task.error = None
    db.commit()

    ev = task.analysis_evidence or {}
    analysis_ctx = AnalysisEvidenceContext(
        session_id=task.analysis_session_id,
        query_id=task.pre_analysis_query_id,
        datasource_id=task.source_datasource_id,
        question=str(ev.get("question") or ""),
        generated_sql=ev.get("generated_sql"),
        insight_summary=ev.get("insight_summary"),
        row_count=int(ev.get("row_count") or 0),
        stats=ev.get("stats"),
        masked_columns=list(ev.get("masked_columns") or []),
    )

    try:
        gen = pipelines_route.generate(
            GenerateRequest(
                project_id=task.project_id,
                requirement=requirement,
                source_datasource_id=task.source_datasource_id,
                target_datasource_id=target_ds_id,
                analysis_context=analysis_ctx,
            ),
            user=user,
            db=db,
        )
        task.pipeline_run_id = gen.run_id
        task.status = (
            EtlaTaskStatus.AWAITING_EXECUTION
            if gen.status.value in ("succeeded", "interrupted")
            else EtlaTaskStatus.FAILED
        )
        if task.status is EtlaTaskStatus.FAILED:
            task.error = gen.error or gen.unsupported_reason or "迁移方案生成失败"
        _append_step(
            task,
            "hybrid_migration_plan",
            gen.status.value,
            {"pipeline_run_id": str(gen.run_id)},
        )
        record_audit(
            db,
            event_type=EVENT_ORCHESTRATOR_MIGRATION_CONFIRMED,
            actor=f"user:{user.id}",
            project_id=task.project_id,
            payload={
                "task_id": str(task.id),
                "pipeline_run_id": str(gen.run_id),
                "pre_analysis_query_id": (
                    str(task.pre_analysis_query_id) if task.pre_analysis_query_id else None
                ),
            },
        )
        db.commit()
        db.refresh(task)
        return task
    except Exception as exc:
        task.status = EtlaTaskStatus.FAILED
        task.error = exc.message[:512] if isinstance(exc, AppError) else str(exc)[:512]
        _append_step(task, "hybrid_migration_plan", "failed", {"error": task.error})
        db.commit()
        raise


def reconcile_hybrid_task(
    db: Session,
    *,
    task: EtlaTask,
    payload: ReconcileHybridTaskRequest,
    user: User,
) -> EtlaTask:
    """Hybrid 阶段 3：迁移真实执行成功后，使用 Analysis Engine 只读分析 Target 并输出对账。"""
    require_project_member(task.project_id, user, db)

    if task.resolved_intent != "hybrid":
        raise ResourceConflict("仅 hybrid 任务支持迁移后对账阶段")
    if task.status not in (EtlaTaskStatus.AWAITING_EXECUTION, EtlaTaskStatus.FAILED):
        raise ResourceConflict(f"任务当前状态为 {task.status.value}，无法执行迁移后对账")
    if task.target_datasource_id is None:
        raise ResourceConflict("缺少目标数据源，无法执行迁移后对账")

    # 双重硬门禁：前置 Analysis 必须成功 + 必须关联归属本流程且真实执行成功的 ExecutionRun
    _require_succeeded_pre_analysis(db, task)
    exec_run = _require_succeeded_execution_run(db, task, payload.execution_run_id)
    task.execution_run_id = exec_run.id

    task.status = EtlaTaskStatus.RECONCILING_TARGET
    task.error = None
    db.commit()

    question = (
        payload.target_question
        or f"迁移后目标端核验：{(task.analysis_evidence or {}).get('question') or task.user_prompt}"
    )
    try:
        _, target_query = _execute_analysis_step(
            db,
            project_id=task.project_id,
            datasource_id=task.target_datasource_id,
            question=question,
            title=f"Hybrid 目标端对账：{task.user_prompt[:40]}",
            user=user,
        )
        task.post_analysis_query_id = target_query.id
        if target_query.status is AnalysisQueryStatus.SUCCEEDED:
            report = _compute_reconciliation(task.analysis_evidence, target_query)
            task.reconciliation_report = report
            task.status = EtlaTaskStatus.SUCCEEDED
            _append_step(
                task,
                "hybrid_post_reconcile",
                "succeeded",
                {
                    "post_analysis_query_id": str(target_query.id),
                    "consistent": report["consistent"],
                },
            )
            record_audit(
                db,
                event_type=EVENT_ORCHESTRATOR_RECONCILED,
                actor=f"user:{user.id}",
                project_id=task.project_id,
                payload={
                    "task_id": str(task.id),
                    "post_analysis_query_id": str(target_query.id),
                    "consistent": report["consistent"],
                    "row_count_delta": report["row_count_delta"],
                },
            )
        else:
            task.status = EtlaTaskStatus.FAILED
            task.error = target_query.error or f"目标端对账分析失败（{target_query.status.value}）"
            _append_step(task, "hybrid_post_reconcile", "failed", {"error": task.error})
        db.commit()
        db.refresh(task)
        return task
    except Exception as exc:
        task.status = EtlaTaskStatus.FAILED
        task.error = exc.message[:512] if isinstance(exc, AppError) else str(exc)[:512]
        _append_step(task, "hybrid_post_reconcile", "failed", {"error": task.error})
        db.commit()
        raise
