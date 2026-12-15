"""受控只读 SQL 执行器与 L3/L4 动态结果脱敏（ETLA P0 安全加固）。

安全策略：
  - L1–L4：基于 sqlglot AST 的确定性只读校验与强制表白名单（fail-closed）；
  - L5：数据库 EXPLAIN 预检；
  - L6：按数据源方言（PostgreSQL / MySQL / Doris / SQLite）强制开启数据库级只读模式
    与语句超时保护；任何只读/超时设置失败一律 fail-closed 阻断并落审计，绝不静默跳过；
  - 事务隔离：查询始终在显式事务中运行并在结束后强制 rollback，绝不 commit；
  - 动态脱敏：查询结果中的 L3/L4 敏感列在返回前完成脱敏，绝不导出明文 PII。
"""

from __future__ import annotations

import logging
import time
import uuid
from dataclasses import dataclass, field
from datetime import date, datetime
from decimal import Decimal
from typing import Any

import sqlglot
from sqlalchemy import Engine, text
from sqlalchemy.exc import OperationalError, SQLAlchemyError
from sqlalchemy.orm import Session
from sqlglot import exp
from sqlglot.errors import ParseError, TokenError

from app.core.errors import PermissionDenied
from app.services.analysis.sql_guard import SqlGuardReport, validate_readonly_sql
from app.services.audit import (
    EVENT_ANALYSIS_BLOCKED,
    EVENT_ANALYSIS_EXECUTED,
    EVENT_ANALYSIS_FAILED,
    EVENT_ANALYSIS_TIMEOUT,
    record_audit,
)
from app.services.sensitivity import SensitivityLevel, assess_column, mask_value

logger = logging.getLogger(__name__)

_TIMEOUT_KEYWORDS = (
    "timeout",
    "timed out",
    "statement timeout",
    "max_execution_time",
    "query_timeout",
    "canceling statement due to statement timeout",
    "maximum statement execution time exceeded",
)


@dataclass(frozen=True)
class AnalysisExecutionResult:
    sql: str
    sql_sha256: str
    columns: list[str]
    rows: list[dict[str, Any]]
    row_count: int
    truncated: bool
    duration_ms: int
    masked_columns: list[str]
    guard_report: SqlGuardReport
    warnings: list[str] = field(default_factory=list)


def _json_safe_value(value: Any) -> Any:
    """将数据库驱动返回的 Decimal / date / datetime / UUID 等转为 JSON 可序列化值。"""
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, uuid.UUID):
        return str(value)
    if isinstance(value, (bytes, bytearray)):
        return f"<bytes:{len(value)}>"
    return str(value)


_SENSITIVITY_RANK: dict[str, int] = {"L1": 1, "L2": 2, "L3": 3, "L4": 4}

# 纯数值聚合函数：输出为统计数值而非原始明细字符串，在未引用敏感列时无需保守脱敏
_NUMERIC_AGG_TYPES: tuple[type[exp.Expression], ...] = tuple(
    cls
    for cls in (
        getattr(exp, "Count", None),
        getattr(exp, "Sum", None),
        getattr(exp, "Avg", None),
        getattr(exp, "Min", None),
        getattr(exp, "Max", None),
    )
    if cls is not None
)


def _higher_level(
    current: SensitivityLevel | None, candidate: SensitivityLevel | None
) -> SensitivityLevel | None:
    if current is None:
        return candidate
    if candidate is None:
        return current
    return (
        candidate
        if _SENSITIVITY_RANK[candidate.value] > _SENSITIVITY_RANK[current.value]
        else current
    )


def _infer_projection_sensitivity(
    sql: str | None,
    dialect: str | None,
    sens_map: dict[str, str],
) -> tuple[dict[str, SensitivityLevel], set[str]]:
    """基于 SQLGlot AST 分析 SELECT 投影列，推导结果别名的敏感级别与保守脱敏集合。

    返回 ``(ast_sensitive_by_alias, conservative_expr_aliases)``：
      - 简单列或列别名（如 ``SELECT customer_phone AS contact``）：将源列 L3/L4 级别传递到结果别名；
      - 表达式若引用了任一 L3/L4 敏感列（如 ``CONCAT(phone, '') AS c``）：继承最高敏感级别；
      - 无法确定来源的非数值聚合表达式（如标量子查询或未知来源字符串表达式）：加入保守脱敏集合，
        当其结果含非空字符串时按 L3 保守脱敏，保留普通字段与数值指标正常展示。
    """
    if not sql or not sql.strip():
        return {}, set()

    dialect_key = (dialect or "").strip().lower()
    sqlglot_dialect: str | None = None
    if "postgres" in dialect_key:
        sqlglot_dialect = "postgres"
    elif "mysql" in dialect_key or "doris" in dialect_key:
        sqlglot_dialect = "mysql"
    elif "sqlite" in dialect_key:
        sqlglot_dialect = "sqlite"

    try:
        parsed = sqlglot.parse_one(sql, read=sqlglot_dialect)
    except (ParseError, TokenError, ValueError):
        return {}, set()

    selects: list[exp.Select] = []
    if isinstance(parsed, exp.Select):
        selects.append(parsed)
    elif isinstance(parsed, (exp.Union, exp.Intersect, exp.Except)):
        for node in parsed.find_all(exp.Select):
            # 仅取顶层集合分支中的 SELECT（跳过嵌套子查询，以免子查询别名污染外层结果列）
            parent = node.parent
            if parent is None or isinstance(parent, (exp.Union, exp.Intersect, exp.Except)):
                selects.append(node)

    inferred: dict[str, SensitivityLevel] = {}
    conservative: set[str] = set()

    for sel in selects:
        for proj in sel.expressions:
            if isinstance(proj, exp.Star):
                continue
            inner = proj.this if isinstance(proj, exp.Alias) else proj
            if isinstance(inner, exp.Star):
                continue

            out_name = (proj.alias_or_name or "").strip().lower()
            if not out_name:
                continue

            # 1) 简单字段引用（含别名）：SELECT customer_phone AS contact
            if isinstance(inner, exp.Column):
                src_name = inner.name.lower()
                declared = sens_map.get(src_name)
                if declared in ("L3", "L4"):
                    inferred[out_name] = _higher_level(
                        inferred.get(out_name), SensitivityLevel(declared)
                    )  # type: ignore[assignment]
                continue

            # 2) 表达式：检查其引用的所有列是否包含 L3/L4 敏感列
            referenced_cols = list(inner.find_all(exp.Column))
            expr_level: SensitivityLevel | None = None
            has_unknown_col = False
            for col_node in referenced_cols:
                c_name = col_node.name.lower()
                declared = sens_map.get(c_name)
                if declared in ("L3", "L4"):
                    expr_level = _higher_level(expr_level, SensitivityLevel(declared))
                elif declared not in ("L1", "L2"):
                    has_unknown_col = True

            if expr_level is not None:
                inferred[out_name] = _higher_level(
                    inferred.get(out_name), expr_level
                )  # type: ignore[assignment]
                continue

            # 3) 无法确定来源的表达式（如标量子查询或含未在 Profile 声明列的复杂表达式）：
            #    排除纯常量、纯数值聚合与日期/时间格式化函数，对其余来源不明表达式标记为保守脱敏
            if isinstance(inner, exp.Literal):
                continue
            if _NUMERIC_AGG_TYPES and isinstance(inner, _NUMERIC_AGG_TYPES):
                continue
            if isinstance(inner, exp.Func) and inner.sql_name().upper() in {
                "TO_CHAR",
                "DATE_FORMAT",
                "DATE_TRUNC",
                "STRFTIME",
                "EXTRACT",
                "YEAR",
                "MONTH",
                "DAY",
                "QUARTER",
                "DATE",
            }:
                continue
            has_subquery = any(inner.find_all(exp.Subquery)) or any(inner.find_all(exp.Select))
            if has_subquery or has_unknown_col or not referenced_cols:
                conservative.add(out_name)

    return inferred, conservative


def mask_result_rows(
    columns: list[str],
    raw_rows: list[dict[str, Any]],
    column_sensitivity: dict[str, str] | None = None,
    *,
    sql: str | None = None,
    dialect: str | None = None,
) -> tuple[list[dict[str, Any]], list[str]]:
    """对查询结果中的 L3/L4 敏感列执行动态脱敏，防问数旁路导出明文 PII。

    脱敏判定优先级：
      1. SQLGlot AST 投影血缘（将原字段 L3/L4 敏感级传递到结果别名与表达式）；
      2. MetadataProfile 中直接命中的列名分级（L3/L4）；
      3. AST 标记为来源不确定的非数值表达式：若结果含字符串值，按 L3 保守脱敏；
      4. 全量结果行兜底识别（不再局限于前 10 行），防止前几行无敏感样本时漏脱敏。
    """
    sens_map = {k.lower(): v for k, v in (column_sensitivity or {}).items()}
    ast_levels, conservative_aliases = _infer_projection_sensitivity(sql, dialect, sens_map)
    level_by_col: dict[str, SensitivityLevel] = {}

    for col in columns:
        col_lower = col.lower()

        # 1) AST 投影敏感级别传递（覆盖 SELECT customer_phone AS contact 及敏感列表达式）
        if col_lower in ast_levels:
            level_by_col[col] = ast_levels[col_lower]
            continue

        # 2) 直接命中 MetadataProfile 列定义
        declared = sens_map.get(col_lower)
        if declared in ("L3", "L4"):
            level_by_col[col] = SensitivityLevel(declared)
            continue

        # 3) 无法确定来源的表达式：若结果存在字符串值，采取保守脱敏策略
        if col_lower in conservative_aliases:
            has_string_val = any(
                isinstance(row.get(col), str) and row.get(col).strip() != ""
                for row in raw_rows
            )
            if has_string_val:
                level_by_col[col] = SensitivityLevel.L3
                continue

        # 4) 全量结果行兜底识别（遍历所有返回行而非仅前 10 行，消除采样盲点）
        all_samples = [
            str(row.get(col))
            for row in raw_rows
            if row.get(col) is not None and str(row.get(col)).strip() != ""
        ]
        # 未在 Profile 中声明为安全列时同时结合列名与全量值评估；已声明为 L1/L2 时仅校验值本身防误伤
        assess_name = "" if declared in ("L1", "L2") else col
        inferred = assess_column(assess_name, all_samples)
        if inferred.level in (SensitivityLevel.L3, SensitivityLevel.L4):
            level_by_col[col] = inferred.level

    if not level_by_col:
        return raw_rows, []

    masked_rows: list[dict[str, Any]] = []
    for row in raw_rows:
        new_row = dict(row)
        for col, level in level_by_col.items():
            if new_row.get(col) is not None:
                new_row[col] = mask_value(new_row[col], level)
        masked_rows.append(new_row)

    return masked_rows, sorted(level_by_col.keys())


def _resolve_strategy_dialect(dialect: str, datasource_type: str | None) -> str:
    """结合实际数据库驱动方言与业务 datasource_type 确定只读策略。

    - 若实际连接引擎为 sqlite（如离线测试引擎），走 sqlite 只读策略；
    - 若实际连接引擎为 mysql 协议，依据 datasource_type 精确区分 doris 与 mysql；
    - 若实际连接引擎为 postgres，走 postgresql 策略。
    """
    d = (dialect or "").strip().lower()
    ds = (datasource_type or "").strip().lower()
    if "sqlite" in d:
        return "sqlite"
    if "postgres" in d:
        return "postgresql"
    if "mysql" in d:
        return "doris" if ds == "doris" else "mysql"
    if ds in ("doris", "mysql", "postgresql", "postgres", "sqlite"):
        return "postgresql" if ds == "postgres" else ds
    return d or "unknown"


def _apply_readonly_session(
    conn: Any,
    dialect: str,
    timeout_seconds: int,
    *,
    datasource_type: str | None = None,
) -> list[str]:
    """L6 分方言数据库级只读模式与超时硬约束（严格 fail-closed）。

    返回实际执行的保护语句列表（便于审计与单测验证）。
    任何只读模式或超时设置失败、或未知方言，一律抛出 :class:`PermissionDenied`。
    """
    timeout_sec = max(1, int(timeout_seconds))
    timeout_ms = timeout_sec * 1000
    strategy = _resolve_strategy_dialect(dialect, datasource_type)
    statements: list[str]

    if strategy == "sqlite":
        statements = ["PRAGMA query_only = ON"]
    elif strategy == "postgresql":
        statements = [
            "SET LOCAL TRANSACTION READ ONLY",
            f"SET LOCAL statement_timeout = {timeout_ms}",
            f"SET LOCAL lock_timeout = {min(timeout_ms, 5000)}",
        ]
    elif strategy == "mysql":
        statements = [
            "SET SESSION TRANSACTION READ ONLY",
            f"SET SESSION MAX_EXECUTION_TIME = {timeout_ms}",
        ]
    elif strategy == "doris":
        # Doris FE：强制设置会话级 query_timeout（单位秒）与只读事务标志；任一失败即 fail-closed
        statements = [
            "SET SESSION TRANSACTION READ ONLY",
            f"SET SESSION query_timeout = {timeout_sec}",
        ]
    else:
        raise PermissionDenied(
            f"L6 拦截：不支持的数据源只读策略（dialect={dialect}, type={datasource_type}），"
            "已按 fail-closed 拒绝执行"
        )

    executed: list[str] = []
    for stmt in statements:
        try:
            conn.execute(text(stmt))
            executed.append(stmt)
        except Exception as exc:  # noqa: BLE001 —— 只读或超时设置失败必须 fail-closed
            logger.warning(
                "L6 只读/超时会话保护设置失败 [strategy=%s stmt=%s]：%s",
                strategy,
                stmt,
                exc,
            )
            raise PermissionDenied(
                f"L6 拦截：数据库只读或超时保护设置失败（{strategy}: {stmt}），"
                f"已按 fail-closed 拒绝执行（{exc.__class__.__name__}）"
            ) from exc
    return executed


def _explain_sql(conn: Any, dialect: str, sql: str) -> None:
    """L5 EXPLAIN 预检。"""
    prefix = "EXPLAIN QUERY PLAN " if "sqlite" in dialect.lower() else "EXPLAIN "
    conn.execute(text(prefix + sql))


def _is_timeout_error(exc: Exception) -> bool:
    msg = str(getattr(exc, "orig", None) or exc).lower()
    return any(kw in msg for kw in _TIMEOUT_KEYWORDS)


def _record_audit_safe(
    audit_db: Session | None,
    *,
    event_type: str,
    actor: str | None,
    project_id: uuid.UUID | None,
    payload: dict[str, Any],
) -> None:
    if audit_db is None or actor is None:
        return
    record_audit(
        audit_db,
        event_type=event_type,
        actor=actor,
        project_id=project_id,
        payload=payload,
    )
    audit_db.commit()


def execute_readonly_query(
    engine: Engine,
    raw_sql: str,
    *,
    allowed_tables: set[str] | None = None,
    column_sensitivity: dict[str, str] | None = None,
    max_rows: int = 500,
    timeout_seconds: int = 15,
    run_explain: bool = True,
    datasource_type: str | None = None,
    default_schema: str | None = None,
    audit_db: Session | None = None,
    actor: str | None = None,
    project_id: uuid.UUID | None = None,
    datasource_id: uuid.UUID | None = None,
) -> AnalysisExecutionResult:
    """完整执行 AST 安全校验、分方言只读超时保护、限时查询、结果脱敏与 M11 审计留痕。"""
    dialect = getattr(getattr(engine, "dialect", None), "name", "") or ""
    guard = validate_readonly_sql(
        raw_sql,
        allowed_tables=allowed_tables,
        max_rows=max_rows,
        dialect=datasource_type or dialect,
        default_schema=default_schema,
    )
    if not guard.allowed:
        _record_audit_safe(
            audit_db,
            event_type=EVENT_ANALYSIS_BLOCKED,
            actor=actor,
            project_id=project_id,
            payload={
                "datasource_id": str(datasource_id) if datasource_id else None,
                "sql_sha256": guard.sql_sha256,
                "referenced_tables": guard.referenced_tables,
                "violations": guard.violations,
            },
        )
        raise PermissionDenied("；".join(guard.violations))

    started = time.perf_counter()
    try:
        with engine.connect() as conn:
            trans = conn.begin()
            try:
                readonly_guards = _apply_readonly_session(
                    conn,
                    dialect,
                    timeout_seconds,
                    datasource_type=datasource_type,
                )
                if run_explain:
                    _explain_sql(conn, dialect, guard.sanitized_sql)
                cursor = conn.execute(text(guard.sanitized_sql))
                columns = list(cursor.keys())
                fetched = cursor.fetchmany(max_rows + 1)
            finally:
                # 始终回滚只读事务，绝不 commit，彻底杜绝隐式写提交
                if trans.is_active:
                    trans.rollback()
    except PermissionDenied as exc:
        _record_audit_safe(
            audit_db,
            event_type=EVENT_ANALYSIS_BLOCKED,
            actor=actor,
            project_id=project_id,
            payload={
                "datasource_id": str(datasource_id) if datasource_id else None,
                "sql_sha256": guard.sql_sha256,
                "referenced_tables": guard.referenced_tables,
                "violations": [exc.message],
            },
        )
        raise
    except (OperationalError, SQLAlchemyError) as exc:
        duration_ms = int((time.perf_counter() - started) * 1000)
        is_timeout = _is_timeout_error(exc)
        _record_audit_safe(
            audit_db,
            event_type=EVENT_ANALYSIS_TIMEOUT if is_timeout else EVENT_ANALYSIS_FAILED,
            actor=actor,
            project_id=project_id,
            payload={
                "datasource_id": str(datasource_id) if datasource_id else None,
                "sql_sha256": guard.sql_sha256,
                "referenced_tables": guard.referenced_tables,
                "duration_ms": duration_ms,
                "timeout_seconds": timeout_seconds,
                "error_type": exc.__class__.__name__,
            },
        )
        raise

    duration_ms = int((time.perf_counter() - started) * 1000)
    truncated = len(fetched) > max_rows
    sliced = fetched[:max_rows]
    raw_rows = [
        {col: _json_safe_value(val) for col, val in zip(columns, row, strict=True)}
        for row in sliced
    ]
    masked_rows, masked_columns = mask_result_rows(
        columns,
        raw_rows,
        column_sensitivity,
        sql=guard.sanitized_sql,
        dialect=datasource_type or dialect,
    )

    _record_audit_safe(
        audit_db,
        event_type=EVENT_ANALYSIS_EXECUTED,
        actor=actor,
        project_id=project_id,
        payload={
            "datasource_id": str(datasource_id) if datasource_id else None,
            "sql_sha256": guard.sql_sha256,
            "referenced_tables": guard.referenced_tables,
            "row_count": len(masked_rows),
            "truncated": truncated,
            "duration_ms": duration_ms,
            "masked_columns": masked_columns,
            "readonly_guards": readonly_guards,
        },
    )

    return AnalysisExecutionResult(
        sql=guard.sanitized_sql,
        sql_sha256=guard.sql_sha256,
        columns=columns,
        rows=masked_rows,
        row_count=len(masked_rows),
        truncated=truncated,
        duration_ms=duration_ms,
        masked_columns=masked_columns,
        guard_report=guard,
        warnings=list(guard.warnings),
    )
