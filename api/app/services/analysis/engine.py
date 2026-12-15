"""ETLA Analysis 智能问数引擎（NL2SQL + EXPLAIN 反思纠错 + 统计与图表，ETLA P2）。"""

import logging
import uuid
from collections.abc import Callable
from typing import Any

from sqlalchemy import Engine
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from app.core.config import settings
from app.core.errors import PermissionDenied
from app.models.analysis import AnalysisQuery, AnalysisQueryStatus, AnalysisSession
from app.services.analysis.analyzer import (
    build_chart_spec,
    build_insight_summary,
    compute_deterministic_stats,
)
from app.services.analysis.executor import execute_readonly_query
from app.services.audit import EVENT_ANALYSIS_BLOCKED, EVENT_ANALYSIS_FAILED, record_audit
from app.services.endpoint_context import EndpointContext
from app.services.llm import LLMClient, Message

logger = logging.getLogger(__name__)

MAX_SQL_REPAIR_ATTEMPTS = 2
MAX_PREVIEW_ROWS = 100

_NL2SQL_SYSTEM = """你是 ETLA 平台的【只读 SQL 分析师】。

请根据数据源的表结构，把用户的自然语言问题翻译为一条**只读 SELECT 查询**。

铁律（违反即视为失败）：
1. 只输出一个 JSON 对象，不要输出 Markdown 代码块或多余解释。
2. 只能生成单条 SELECT（或 WITH ... SELECT）查询，严禁任何写操作、DDL、多语句分号或系统表访问。
3. 只使用下方表结构中真实存在的表名和列名，严禁编造字段。
4. 尽量显式给出合理的 LIMIT（不超过上限），聚合查询按指标降序或时间升序排列。

输出 JSON 结构：
{
  "sql": "只读 SELECT 语句",
  "reasoning": "一句话说明查询口径",
  "chart_hint": "kpi | bar | line | pie | table"
}"""

_SQL_REPAIR_SYSTEM = """你是 ETLA 平台的【SQL 语法纠错器】。

上一条只读 SQL 在数据库 EXPLAIN/执行阶段报错。请根据报错信息输出修正后的单条只读 SELECT SQL。
只输出 JSON：
{
  "sql": "修正后的只读 SELECT 语句",
  "reasoning": "修正说明",
  "chart_hint": "bar|line|pie|kpi|table"
}"""


_DB_PRIVILEGE_ERROR_KEYWORDS = (
    "permission denied",
    "insufficientprivilege",
    "access denied",
    "select command denied",
    "not authorized",
)


def _is_db_privilege_error(db_err: str) -> bool:
    lower = (db_err or "").lower()
    return any(kw in lower for kw in _DB_PRIVILEGE_ERROR_KEYWORDS)


def _column_sensitivity_map(endpoint: EndpointContext) -> dict[str, str]:
    mapping: dict[str, str] = {}
    for table in endpoint.tables:
        for col in table.get("columns") or []:
            name = str(col.get("name") or "")
            level = str(col.get("level") or "L2")
            if name and (name not in mapping or level > mapping[name]):
                mapping[name] = level
    return mapping


def _build_nl2sql_messages(
    *, question: str, endpoint: EndpointContext, max_rows: int
) -> list[Message]:
    return [
        Message(role="system", content=_NL2SQL_SYSTEM),
        Message(
            role="user",
            content=(
                f"【目标方言】{endpoint.type}\n"
                f"【最大返回行数】{max_rows}\n\n"
                f"【可用表结构】\n{endpoint.to_prompt_text()}\n\n"
                f"【用户问题】\n{question}"
            ),
        ),
    ]


def _build_sql_repair_messages(
    *, question: str, endpoint: EndpointContext, failed_sql: str, db_error: str
) -> list[Message]:
    return [
        Message(role="system", content=_SQL_REPAIR_SYSTEM),
        Message(
            role="user",
            content=(
                f"【目标方言】{endpoint.type}\n"
                f"【可用表结构】\n{endpoint.to_prompt_text()}\n\n"
                f"【用户问题】\n{question}\n"
                f"【失败 SQL】\n{failed_sql}\n"
                f"【数据库报错】\n{db_error[:400]}"
            ),
        ),
    ]


def run_analysis_query(
    db: Session,
    *,
    session: AnalysisSession,
    question: str,
    endpoint: EndpointContext,
    dw_engine: Engine,
    llm: LLMClient,
    actor: str,
    user_id: uuid.UUID,
    max_rows: int | None = None,
    timeout_seconds: int | None = None,
    max_repairs: int = MAX_SQL_REPAIR_ATTEMPTS,
    on_stage: Callable[[str, dict[str, Any]], None] | None = None,
) -> AnalysisQuery:
    """执行一次完整的自然语言问数闭环并持久化 ``AnalysisQuery``。"""
    emit = on_stage or (lambda _stage, _data: None)
    effective_max_rows = max_rows or settings.analysis_max_rows
    effective_timeout = timeout_seconds or settings.analysis_timeout_seconds
    profile_uuid = uuid.UUID(endpoint.profile_id) if endpoint.profile_id else None

    record = AnalysisQuery(
        session_id=session.id,
        project_id=session.project_id,
        datasource_id=session.datasource_id,
        profile_id=profile_uuid,
        created_by=user_id,
        question=question,
        status=AnalysisQueryStatus.RUNNING,
    )
    db.add(record)
    db.commit()
    db.refresh(record)

    allowed_tables = {t.strip() for t in endpoint.table_names if t and t.strip()}
    if not endpoint.profile_id or not allowed_tables:
        reason = "L3 拦截：当前数据源缺少有效 MetadataProfile 或授权表白名单为空，拒绝执行分析查询"
        record.status = AnalysisQueryStatus.BLOCKED
        record.error = reason
        record_audit(
            db,
            event_type=EVENT_ANALYSIS_BLOCKED,
            actor=actor,
            project_id=session.project_id,
            payload={
                "datasource_id": str(session.datasource_id),
                "profile_id": endpoint.profile_id,
                "violations": [reason],
            },
        )
        db.commit()
        db.refresh(record)
        emit("blocked", {"error": record.error})
        return record

    sensitivity_map = _column_sensitivity_map(endpoint)
    default_schema = (
        str(endpoint.config.get("schema") or endpoint.config.get("database") or "").strip() or None
    )

    emit("generate_sql", {"message": "正在生成只读 SQL..."})
    try:
        generated = llm.complete_json(
            _build_nl2sql_messages(
                question=question, endpoint=endpoint, max_rows=effective_max_rows
            )
        )
    except Exception as exc:  # noqa: BLE001
        detail = getattr(exc, "message", None) or str(exc)
        logger.warning("Analysis NL2SQL 生成失败：%s - %s", exc.__class__.__name__, detail)
        record.status = AnalysisQueryStatus.FAILED
        record.error = f"NL2SQL 生成失败：{exc.__class__.__name__}（{detail[:200]}）"
        record_audit(
            db,
            event_type=EVENT_ANALYSIS_FAILED,
            actor=actor,
            project_id=session.project_id,
            payload={
                "datasource_id": str(session.datasource_id),
                "stage": "generate_sql",
                "error_type": exc.__class__.__name__,
            },
        )
        db.commit()
        db.refresh(record)
        emit("failed", {"error": record.error})
        return record

    sql = str(generated.get("sql") or "").strip()
    chart_hint = str(generated.get("chart_hint") or "").strip() or None
    attempts = 0

    while True:
        emit("validate_and_execute", {"attempt": attempts + 1, "sql": sql})
        try:
            exec_res = execute_readonly_query(
                dw_engine,
                sql,
                allowed_tables=allowed_tables,
                column_sensitivity=sensitivity_map,
                max_rows=effective_max_rows,
                timeout_seconds=effective_timeout,
                run_explain=True,
                datasource_type=endpoint.type,
                default_schema=default_schema,
                audit_db=db,
                actor=actor,
                project_id=session.project_id,
                datasource_id=session.datasource_id,
            )
            break
        except PermissionDenied as exc:
            # 安全拦截一律立即终止，绝不让 LLM 重试绕过安全防线
            record.status = AnalysisQueryStatus.BLOCKED
            record.generated_sql = sql
            record.repair_attempts = attempts
            record.error = exc.message[:512]
            db.commit()
            db.refresh(record)
            emit("blocked", {"error": record.error})
            return record
        except SQLAlchemyError as exc:
            db_err = str(exc.orig if getattr(exc, "orig", None) else exc)
            if _is_db_privilege_error(db_err):
                # 数据库账号权限不足无法通过改写 SQL 修复，立即快速失败并提示授权，不浪费 LLM 重试
                record.status = AnalysisQueryStatus.FAILED
                record.generated_sql = sql
                record.repair_attempts = attempts
                record.error = (
                    f"数据库只读账号权限不足（请为该库表授予 SELECT 权限）：{db_err[:300]}"
                )
                db.commit()
                db.refresh(record)
                emit("failed", {"error": record.error})
                return record
            if attempts >= max_repairs:
                record.status = AnalysisQueryStatus.FAILED
                record.generated_sql = sql
                record.repair_attempts = attempts
                record.error = f"SQL 执行失败（已纠错 {attempts} 轮）：{db_err[:350]}"
                db.commit()
                db.refresh(record)
                emit("failed", {"error": record.error})
                return record
            attempts += 1
            emit("repair_sql", {"attempt": attempts, "error": db_err[:200]})
            try:
                repaired = llm.complete_json(
                    _build_sql_repair_messages(
                        question=question,
                        endpoint=endpoint,
                        failed_sql=sql,
                        db_error=db_err,
                    )
                )
            except Exception as repair_exc:  # noqa: BLE001
                detail = getattr(repair_exc, "message", None) or str(repair_exc)
                record.status = AnalysisQueryStatus.FAILED
                record.generated_sql = sql
                record.repair_attempts = attempts
                record.error = (
                    f"SQL 自动纠错调用失败：{repair_exc.__class__.__name__}"
                    f"（{detail[:120]}）；原数据库报错：{db_err[:200]}"
                )
                db.commit()
                db.refresh(record)
                emit("failed", {"error": record.error})
                return record
            sql = str(repaired.get("sql") or "").strip()
            if repaired.get("chart_hint"):
                chart_hint = str(repaired["chart_hint"]).strip()

    emit("analyze", {"row_count": exec_res.row_count})
    stats = compute_deterministic_stats(exec_res.columns, exec_res.rows)
    chart_spec = build_chart_spec(
        exec_res.columns, exec_res.rows, title=question[:40], chart_hint=chart_hint
    )
    insight = build_insight_summary(
        question, stats, chart_spec, exec_res.masked_columns
    )

    record.status = AnalysisQueryStatus.SUCCEEDED
    record.generated_sql = exec_res.sql
    record.sql_sha256 = exec_res.sql_sha256
    record.repair_attempts = attempts
    record.row_count = exec_res.row_count
    record.duration_ms = exec_res.duration_ms
    record.guard_report = exec_res.guard_report.as_dict()
    record.masked_columns = exec_res.masked_columns
    record.stats = stats
    record.chart_spec = chart_spec
    record.insight_summary = insight
    record.result_columns = exec_res.columns
    record.result_preview = exec_res.rows[:MAX_PREVIEW_ROWS]
    db.commit()
    db.refresh(record)
    emit("completed", {"query_id": str(record.id), "row_count": record.row_count})
    return record
