"""受控只读 SQL 执行器与 L3/L4 动态结果脱敏（ETLA P1）。"""

import logging
import time
import uuid
from dataclasses import dataclass, field
from typing import Any

from sqlalchemy import Engine, text
from sqlalchemy.orm import Session

from app.core.errors import PermissionDenied
from app.services.analysis.sql_guard import SqlGuardReport, validate_readonly_sql
from app.services.audit import (
    EVENT_ANALYSIS_BLOCKED,
    EVENT_ANALYSIS_EXECUTED,
    record_audit,
)
from app.services.sensitivity import SensitivityLevel, assess_column, mask_value

logger = logging.getLogger(__name__)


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


def mask_result_rows(
    columns: list[str],
    raw_rows: list[dict[str, Any]],
    column_sensitivity: dict[str, str] | None = None,
) -> tuple[list[dict[str, Any]], list[str]]:
    """对查询结果中的 L3/L4 敏感列执行动态脱敏，防问数旁路导出明文 PII。"""
    sens_map = {k.lower(): v for k, v in (column_sensitivity or {}).items()}
    level_by_col: dict[str, SensitivityLevel] = {}

    for col in columns:
        declared = sens_map.get(col.lower())
        if declared in ("L3", "L4"):
            level_by_col[col] = SensitivityLevel(declared)
            continue
        # 若列是表达式别名（如 col_alias）未在 MetadataProfile 中显式命中，用前 10 行做值域兜底识别
        samples = [str(row.get(col)) for row in raw_rows[:10] if row.get(col) is not None]
        inferred = assess_column(col, samples)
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


def _apply_readonly_session(conn: Any, dialect: str, timeout_seconds: int) -> None:
    """L6 数据库级只读事务与超时保护（按方言尽力施加硬约束）。"""
    d = dialect.lower()
    if "sqlite" in d:
        conn.execute(text("PRAGMA query_only = ON"))
    elif "postgres" in d:
        conn.execute(text("SET LOCAL TRANSACTION READ ONLY"))
        conn.execute(text(f"SET LOCAL statement_timeout = '{int(timeout_seconds)}s'"))
    elif "mysql" in d or "doris" in d:
        try:
            conn.execute(text("SET SESSION TRANSACTION READ ONLY"))
        except Exception:  # noqa: BLE001 —— 部分 Doris 版本不支持该会话变量
            logger.debug("方言 %s 不支持 SET SESSION TRANSACTION READ ONLY，已跳过", d)
        try:
            conn.execute(text(f"SET SESSION MAX_EXECUTION_TIME = {int(timeout_seconds) * 1000}"))
        except Exception:  # noqa: BLE001
            logger.debug("方言 %s 不支持 MAX_EXECUTION_TIME，已跳过", d)


def _explain_sql(conn: Any, dialect: str, sql: str) -> None:
    """L5 EXPLAIN 预检（修复 Data-Agent 缺少空格的 ``explain{sql}`` 缺陷）。"""
    prefix = "EXPLAIN QUERY PLAN " if "sqlite" in dialect.lower() else "EXPLAIN "
    conn.execute(text(prefix + sql))


def execute_readonly_query(
    engine: Engine,
    raw_sql: str,
    *,
    allowed_tables: set[str] | None = None,
    column_sensitivity: dict[str, str] | None = None,
    max_rows: int = 500,
    timeout_seconds: int = 15,
    run_explain: bool = True,
    audit_db: Session | None = None,
    actor: str | None = None,
    project_id: uuid.UUID | None = None,
    datasource_id: uuid.UUID | None = None,
) -> AnalysisExecutionResult:
    """完整执行 6 层只读安全校验、限时只读查询、结果脱敏与 M11 审计留痕。"""
    guard = validate_readonly_sql(
        raw_sql,
        allowed_tables=allowed_tables,
        max_rows=max_rows,
    )
    if not guard.allowed:
        if audit_db is not None and actor is not None:
            record_audit(
                audit_db,
                event_type=EVENT_ANALYSIS_BLOCKED,
                actor=actor,
                project_id=project_id,
                payload={
                    "datasource_id": str(datasource_id) if datasource_id else None,
                    "sql_sha256": guard.sql_sha256,
                    "violations": guard.violations,
                },
            )
            audit_db.commit()
        raise PermissionDenied("；".join(guard.violations))

    dialect = engine.dialect.name
    started = time.perf_counter()

    with engine.connect() as conn:
        _apply_readonly_session(conn, dialect, timeout_seconds)
        if run_explain:
            _explain_sql(conn, dialect, guard.sanitized_sql)
        cursor = conn.execute(text(guard.sanitized_sql))
        columns = list(cursor.keys())
        fetched = cursor.fetchmany(max_rows + 1)

    duration_ms = int((time.perf_counter() - started) * 1000)
    truncated = len(fetched) > max_rows
    sliced = fetched[:max_rows]
    raw_rows = [dict(zip(columns, row, strict=True)) for row in sliced]
    masked_rows, masked_columns = mask_result_rows(columns, raw_rows, column_sensitivity)

    if audit_db is not None and actor is not None:
        record_audit(
            audit_db,
            event_type=EVENT_ANALYSIS_EXECUTED,
            actor=actor,
            project_id=project_id,
            payload={
                "datasource_id": str(datasource_id) if datasource_id else None,
                "sql_sha256": guard.sql_sha256,
                "referenced_tables": guard.referenced_tables,
                "row_count": len(masked_rows),
                "duration_ms": duration_ms,
                "masked_columns": masked_columns,
            },
        )
        audit_db.commit()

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
