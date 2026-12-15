"""ETLA Unified Orchestrator：统一意图路由、跨引擎任务编排、状态持久化与全表聚合对账。

职责边界：
  1. 统一理解用户意图（analysis / migration / hybrid），调度 Analysis Engine 与 ETL Engine；
  2. 不重复实现双引擎内部业务逻辑（安全网关、NL2SQL、语义检索、门禁与渲染均委托原引擎）；
  3. 支持直接复用已有成功的 AnalysisQuery 创建 Hybrid 任务（服务端强校验权限与状态，不重跑分析）；
  4. Analysis 结论只能作为迁移规划的只读证据，绝不直接触发任何数据写入；
  5. 所有写入操作必须继续经过 ETL 原有冻结、Gate、双维 Approval、ToolBroker 与受管执行链路；
  6. 迁移后对账基于 EtlPlan 明确的源/目标表与字段映射关系执行只读全表聚合查询（COUNT /
     NULL COUNT / SUM），区分任务状态（succeeded）与数据一致性（consistent），无法比较项明确标
     记为 unavailable，绝不把限量预览当作全表统计。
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
from app.core.errors import AppError, ResourceConflict, ResourceNotFound
from app.models.analysis import AnalysisQuery, AnalysisQueryStatus, AnalysisSession
from app.models.datasource import Datasource
from app.models.etla_task import EtlaTask, EtlaTaskMode, EtlaTaskStatus
from app.models.execution import ExecutionRun, ExecutionRunStatus
from app.models.identity import User, UserRole
from app.models.version import PipelineVersion
from app.schemas.orchestrator import (
    ConfirmHybridMigrationRequest,
    CreateEtlaTaskRequest,
    CreateHybridFromAnalysisRequest,
    ReconcileHybridTaskRequest,
)
from app.schemas.pipeline import AnalysisEvidenceContext, GenerateRequest
from app.services.analysis import runtime as analysis_runtime
from app.services.analysis.engine import run_analysis_query
from app.services.analysis.executor import execute_readonly_query
from app.services.audit import (
    EVENT_ORCHESTRATOR_MIGRATION_CONFIRMED,
    EVENT_ORCHESTRATOR_RECONCILED,
    EVENT_ORCHESTRATOR_TASK_CREATED,
    EVENT_ORCHESTRATOR_TASK_FAILED,
    record_audit,
)
from app.services.field_mapping import classify_sql_type, is_valid_field_identifier

EtlaIntent = Literal["analysis", "migration", "hybrid"]

_NUMERIC_FAMILIES = frozenset({"integer", "float", "decimal"})
_MAX_RECONCILE_FIELDS = 8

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


def _open_readonly_engine(datasource: Datasource):
    """优先走 analysis.runtime，同时兼容测试对 routes.analysis.open_readonly_engine 的打桩。"""
    return analysis_route.open_readonly_engine(datasource)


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
    datasource = db.get(Datasource, datasource_id)
    if datasource is None or datasource.project_id != project_id:
        raise ResourceNotFound("数据源不存在或不属于当前项目")
    require_project_member(datasource.project_id, user, db)
    profile = analysis_runtime.require_valid_profile(db, datasource.id)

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

    ds_verified, endpoint = analysis_runtime.revalidate_analysis_context(db, session, user)
    dw_engine = _open_readonly_engine(ds_verified)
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


def _run_aggregate_query(
    db: Session,
    *,
    datasource: Datasource,
    table_name: str,
    fields: list[str],
    sum_flags: list[bool],
    user: User,
) -> dict[str, Any]:
    """对单端表执行明确的只读全表聚合查询（COUNT + NULL COUNT + 数值列 SUM）。"""
    profile = analysis_runtime.require_valid_profile(db, datasource.id)
    endpoint = analysis_runtime.build_endpoint_for_profile(datasource, profile)
    allowed_tables = {t.strip() for t in endpoint.table_names if t and t.strip()}
    if table_name not in allowed_tables:
        raise ResourceConflict(f"对账目标表 {table_name} 不在数据源授权表白名单内")

    select_items = ["COUNT(*) AS __row_count"]
    for idx, (col, do_sum) in enumerate(zip(fields, sum_flags, strict=True)):
        select_items.append(
            f"SUM(CASE WHEN {col} IS NULL THEN 1 ELSE 0 END) AS __null_{idx}"
        )
        if do_sum:
            select_items.append(f"SUM({col}) AS __sum_{idx}")

    sql = f"SELECT {', '.join(select_items)} FROM {table_name} LIMIT 1"
    cfg = datasource.config or {}
    default_schema = str(cfg.get("schema") or cfg.get("database") or "").strip() or None

    dw_engine = _open_readonly_engine(datasource)
    try:
        res = execute_readonly_query(
            dw_engine,
            sql,
            allowed_tables=allowed_tables,
            column_sensitivity={},
            max_rows=1,
            run_explain=True,
            datasource_type=datasource.type.value,
            default_schema=default_schema,
            audit_db=db,
            actor=f"user:{user.id}",
            project_id=datasource.project_id,
            datasource_id=datasource.id,
        )
    finally:
        dw_engine.dispose()

    return res.rows[0] if res.rows else {}


def _run_full_table_reconciliation(
    db: Session,
    *,
    task: EtlaTask,
    exec_run: ExecutionRun,
    user: User,
) -> dict[str, Any]:
    """基于已执行版本 EtlPlan 的明确表/字段映射执行迁移前后全表聚合对账。

    对账维度：
      1. COUNT：源表与目标表全表行数；
      2. NULL COUNT：关键映射字段的空值数；
      3. SUM：两端均为数值型的映射字段求和；非数值或类型缺失字段明确标记 unavailable。
    """
    version = db.get(PipelineVersion, exec_run.version_id)
    plan = (version.etl_plan if version else None) or {}
    source_table = str(plan.get("source_table") or "").strip()
    target_table = str(plan.get("target_table") or "").strip()

    if not source_table or not target_table:
        return {
            "mode": "full_table_aggregate",
            "source_table": source_table or None,
            "target_table": target_table or None,
            "source_row_count": None,
            "target_row_count": None,
            "row_count_delta": None,
            "row_count_matched": False,
            "count": {"status": "unavailable", "reason": "方案缺少源表或目标表定义"},
            "null_counts": [],
            "sums": [],
            "unavailable_metrics": [
                {"metric": "count", "field": "*", "reason": "方案缺少源表或目标表定义"}
            ],
            "discrepancies": ["无法执行全表对账：方案缺少源表或目标表定义"],
            "consistent": False,
        }

    src_ds = db.get(Datasource, task.source_datasource_id) if task.source_datasource_id else None
    tgt_ds = db.get(Datasource, task.target_datasource_id) if task.target_datasource_id else None
    if src_ds is None or tgt_ds is None:
        raise ResourceConflict("对账缺少源或目标数据源")

    src_profile = analysis_runtime.require_valid_profile(db, src_ds.id)
    tgt_profile = analysis_runtime.require_valid_profile(db, tgt_ds.id)
    src_ep = analysis_runtime.build_endpoint_for_profile(src_ds, src_profile)
    tgt_ep = analysis_runtime.build_endpoint_for_profile(tgt_ds, tgt_profile)
    src_col_map = src_ep.column_map(source_table)
    tgt_col_map = tgt_ep.column_map(target_table)

    raw_mappings = list(plan.get("field_mappings") or [])
    pairs: list[tuple[str, str, bool, str | None]] = []
    unavailable_metrics: list[dict[str, Any]] = []

    for item in raw_mappings[:_MAX_RECONCILE_FIELDS]:
        if not isinstance(item, dict):
            continue
        sf = str(item.get("source_field") or "").strip()
        tf = str(item.get("target_field") or "").strip()
        if not (is_valid_field_identifier(sf) and is_valid_field_identifier(tf)):
            unavailable_metrics.append(
                {
                    "metric": "field",
                    "source_field": sf,
                    "target_field": tf,
                    "reason": "字段名不是安全标识符，跳过聚合对账",
                }
            )
            continue
        if sf not in src_col_map or tf not in tgt_col_map:
            unavailable_metrics.append(
                {
                    "metric": "field",
                    "source_field": sf,
                    "target_field": tf,
                    "reason": "字段在最新元数据 Profile 中缺失，无法比较",
                }
            )
            continue
        s_fam = classify_sql_type(src_col_map[sf].get("type"))
        t_fam = classify_sql_type(tgt_col_map[tf].get("type"))
        if s_fam in _NUMERIC_FAMILIES and t_fam in _NUMERIC_FAMILIES:
            pairs.append((sf, tf, True, None))
        else:
            reason = (
                f"非数值类型（{src_col_map[sf].get('type') or 'unknown'} -> "
                f"{tgt_col_map[tf].get('type') or 'unknown'}），不支持 SUM 对账"
            )
            pairs.append((sf, tf, False, reason))

    src_row = _run_aggregate_query(
        db,
        datasource=src_ds,
        table_name=source_table,
        fields=[p[0] for p in pairs],
        sum_flags=[p[2] for p in pairs],
        user=user,
    )
    tgt_row = _run_aggregate_query(
        db,
        datasource=tgt_ds,
        table_name=target_table,
        fields=[p[1] for p in pairs],
        sum_flags=[p[2] for p in pairs],
        user=user,
    )

    src_count = int(src_row.get("__row_count") or 0)
    tgt_count = int(tgt_row.get("__row_count") or 0)
    count_delta = tgt_count - src_count
    count_matched = count_delta == 0

    discrepancies: list[str] = []
    if not count_matched:
        discrepancies.append(
            f"行数不一致：{source_table}({src_count}) vs {target_table}({tgt_count})，"
            f"差值 {count_delta:+d}"
        )

    null_counts: list[dict[str, Any]] = []
    sums: list[dict[str, Any]] = []
    metric_diffs: dict[str, dict[str, Any]] = {}
    all_consistent = count_matched

    for idx, (sf, tf, do_sum, unavail_reason) in enumerate(pairs):
        s_null = int(src_row.get(f"__null_{idx}") or 0)
        t_null = int(tgt_row.get(f"__null_{idx}") or 0)
        n_delta = t_null - s_null
        n_matched = n_delta == 0
        if not n_matched:
            all_consistent = False
            discrepancies.append(
                f"空值数不一致：{sf}->{tf} 源空值 {s_null}，目标空值 {t_null}（差值 {n_delta:+d}）"
            )
        null_counts.append(
            {
                "source_field": sf,
                "target_field": tf,
                "source_nulls": s_null,
                "target_nulls": t_null,
                "delta": n_delta,
                "matched": n_matched,
                "status": "compared",
            }
        )

        if not do_sum:
            unavailable_metrics.append(
                {
                    "metric": "sum",
                    "source_field": sf,
                    "target_field": tf,
                    "reason": unavail_reason or "不支持 SUM 对账",
                }
            )
            sums.append(
                {
                    "source_field": sf,
                    "target_field": tf,
                    "source_sum": None,
                    "target_sum": None,
                    "delta": None,
                    "matched": None,
                    "status": "unavailable",
                    "reason": unavail_reason,
                }
            )
            continue

        raw_s_sum = src_row.get(f"__sum_{idx}")
        raw_t_sum = tgt_row.get(f"__sum_{idx}")
        s_sum = round(float(raw_s_sum or 0.0), 4)
        t_sum = round(float(raw_t_sum or 0.0), 4)
        s_delta = round(t_sum - s_sum, 4)
        s_matched = abs(s_delta) < 1e-4
        if not s_matched:
            all_consistent = False
            discrepancies.append(
                f"数值汇总不一致：{sf}->{tf} 源 {s_sum}，目标 {t_sum}（差值 {s_delta:+.4f}）"
            )
        entry = {
            "source_field": sf,
            "target_field": tf,
            "source_sum": s_sum,
            "target_sum": t_sum,
            "delta": s_delta,
            "matched": s_matched,
            "status": "compared",
            "reason": None,
        }
        sums.append(entry)
        metric_diffs[f"{sf}->{tf}"] = entry

    return {
        "mode": "full_table_aggregate",
        "source_table": source_table,
        "target_table": target_table,
        "source_row_count": src_count,
        "target_row_count": tgt_count,
        "row_count_delta": count_delta,
        "row_count_matched": count_matched,
        "count": {
            "source": src_count,
            "target": tgt_count,
            "delta": count_delta,
            "matched": count_matched,
            "status": "compared",
        },
        "null_counts": null_counts,
        "sums": sums,
        "metric_diffs": metric_diffs,
        "unavailable_metrics": unavailable_metrics,
        "discrepancies": discrepancies,
        "consistent": all_consistent,
    }


def create_hybrid_task_from_analysis(
    db: Session, *, payload: CreateHybridFromAnalysisRequest, user: User
) -> EtlaTask:
    """复用已有成功的 AnalysisQuery 创建 Hybrid 任务（不重跑分析，严格校验权限与状态）。"""
    require_project_member(payload.project_id, user, db)

    query = db.get(AnalysisQuery, payload.query_id)
    if query is None or query.project_id != payload.project_id:
        raise ResourceNotFound("关联的分析查询记录不存在或不属于当前项目")
    if query.status is not AnalysisQueryStatus.SUCCEEDED:
        raise ResourceConflict(
            f"分析查询当前状态为 {query.status.value}（未成功），无法据此发起 Hybrid 迁移"
        )

    session = db.get(AnalysisSession, query.session_id)
    if session is None or session.project_id != payload.project_id:
        raise ResourceNotFound("关联的分析会话不存在或不属于当前项目")

    src_ds = db.get(Datasource, query.datasource_id)
    if src_ds is None or src_ds.project_id != payload.project_id:
        raise ResourceNotFound("分析查询对应的数据源不存在或不属于当前项目")

    if payload.target_datasource_id is not None:
        tgt_ds = db.get(Datasource, payload.target_datasource_id)
        if tgt_ds is None or tgt_ds.project_id != payload.project_id:
            raise ResourceNotFound("指定的目标数据源不存在或不属于当前项目")

    default_prompt = f"基于只读分析「{query.question}」规划并执行受管数据迁移"
    prompt = (payload.user_prompt or default_prompt).strip()
    evidence = _build_evidence_from_query(query)

    task = EtlaTask(
        project_id=payload.project_id,
        created_by=user.id,
        requested_mode=EtlaTaskMode.HYBRID,
        resolved_intent="hybrid",
        intent_reason="复用已成功的只读分析结果发起 Hybrid 跨引擎编排",
        status=EtlaTaskStatus.AWAITING_CONFIRMATION,
        user_prompt=prompt,
        source_datasource_id=query.datasource_id,
        target_datasource_id=payload.target_datasource_id,
        analysis_session_id=query.session_id,
        pre_analysis_query_id=query.id,
        analysis_evidence=evidence,
        step_log=[],
    )
    _append_step(
        task,
        "hybrid_reuse_analysis",
        "succeeded",
        {"session_id": str(query.session_id), "query_id": str(query.id)},
    )
    db.add(task)
    record_audit(
        db,
        event_type=EVENT_ORCHESTRATOR_TASK_CREATED,
        actor=f"user:{user.id}",
        project_id=payload.project_id,
        payload={
            "task_id": str(task.id),
            "requested_mode": "hybrid",
            "resolved_intent": "hybrid",
            "reused_analysis_query_id": str(query.id),
            "source_datasource_id": str(query.datasource_id),
            "target_datasource_id": (
                str(payload.target_datasource_id) if payload.target_datasource_id else None
            ),
        },
    )
    db.commit()
    db.refresh(task)
    return task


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
    """Hybrid 阶段 2：用户确认/修改迁移需求后，将 Analysis 证据注入 ETL Engine 生成 Plan。"""
    membership = require_project_member(task.project_id, user, db)
    ensure_role(membership, UserRole.MAKER)

    if task.resolved_intent != "hybrid":
        raise ResourceConflict("仅 hybrid 任务支持确认迁移规划阶段")
    if task.status not in (EtlaTaskStatus.AWAITING_CONFIRMATION, EtlaTaskStatus.FAILED):
        raise ResourceConflict(f"任务当前状态为 {task.status.value}，无法确认迁移规划")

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
    """Hybrid 阶段 3：迁移真实执行成功后，执行源/目标全表只读聚合对账并输出差异明细。

    注意：
      - ``task.status == succeeded`` 表示对账流程成功执行完成；
      - ``reconciliation_report["consistent"]`` 独立表示数据指标是否一致；
      - 绝不把限量预览数据统计当作全表统计。
    """
    require_project_member(task.project_id, user, db)

    if task.resolved_intent != "hybrid":
        raise ResourceConflict("仅 hybrid 任务支持迁移后对账阶段")
    if task.status not in (EtlaTaskStatus.AWAITING_EXECUTION, EtlaTaskStatus.FAILED):
        raise ResourceConflict(f"任务当前状态为 {task.status.value}，无法执行迁移后对账")
    if task.target_datasource_id is None:
        raise ResourceConflict("缺少目标数据源，无法执行迁移后对账")

    _require_succeeded_pre_analysis(db, task)
    exec_run = _require_succeeded_execution_run(db, task, payload.execution_run_id)
    task.execution_run_id = exec_run.id

    task.status = EtlaTaskStatus.RECONCILING_TARGET
    task.error = None
    db.commit()

    try:
        report = _run_full_table_reconciliation(db, task=task, exec_run=exec_run, user=user)
        task.reconciliation_report = report
        task.status = EtlaTaskStatus.SUCCEEDED
        _append_step(
            task,
            "hybrid_post_reconcile",
            "succeeded",
            {
                "execution_run_id": str(exec_run.id),
                "consistent": report["consistent"],
                "discrepancy_count": len(report.get("discrepancies") or []),
            },
        )
        record_audit(
            db,
            event_type=EVENT_ORCHESTRATOR_RECONCILED,
            actor=f"user:{user.id}",
            project_id=task.project_id,
            payload={
                "task_id": str(task.id),
                "execution_run_id": str(exec_run.id),
                "consistent": report["consistent"],
                "row_count_delta": report.get("row_count_delta"),
                "discrepancies": (report.get("discrepancies") or [])[:10],
            },
        )
        db.commit()
        db.refresh(task)
        return task
    except Exception as exc:
        task.status = EtlaTaskStatus.FAILED
        task.error = exc.message[:512] if isinstance(exc, AppError) else str(exc)[:512]
        _append_step(task, "hybrid_post_reconcile", "failed", {"error": task.error})
        db.commit()
        raise
