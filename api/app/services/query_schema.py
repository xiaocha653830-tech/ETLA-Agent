"""受控 JDBC 源查询（多表 JOIN / 聚合）的 SQLGlot AST 虚拟 Schema 推导。

用于支撑目标表字段来源于多张源表或聚合别名的 ETL 方案：
  1. 复用 Analysis SQL 安全网关（只读单语句、拒绝 DDL/DML/未知语法、所有引用表必须在源端
     MetadataProfile 白名单内）；
  2. 校验 SELECT 投影中引用的所有物理列均真实存在于源端 MetadataProfile（防模型幻觉）；
  3. 推导每个投影输出列（含 AS 别名与 COUNT/SUM/AVG/MIN/MAX 聚合）的数据类型与最高敏感级，
     供静态门禁（gate.py）与 Hybrid 全表聚合对账（etla_orchestrator.py）统一复用。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

import sqlglot
from sqlglot import exp

from app.services.analysis.sql_guard import validate_readonly_sql
from app.services.endpoint_context import EndpointContext
from app.services.field_mapping import classify_sql_type

_SENSITIVITY_RANK = {"L1": 1, "L2": 2, "L3": 3, "L4": 4}
_RANK_TO_LEVEL = {1: "L1", 2: "L2", 3: "L3", 4: "L4"}

_DIALECT_MAP = {
    "postgresql": "postgres",
    "postgres": "postgres",
    "mysql": "mysql",
    "doris": "mysql",
    "sqlite": "sqlite",
}


@dataclass(frozen=True)
class QuerySchemaResult:
    """从 JDBC query 推导出的虚拟源 Schema 结论。"""

    columns: dict[str, dict[str, Any]] = field(default_factory=dict)
    referenced_tables: list[str] = field(default_factory=list)
    is_multi_table_or_aggregate: bool = False
    errors: list[str] = field(default_factory=list)


def extract_jdbc_source_query(plan: dict[str, Any]) -> str | None:
    """从 EtlPlan.steps 提取 Jdbc 源算子的 SQL query（无则返回 None）。"""
    for step in plan.get("steps") or []:
        if not isinstance(step, dict):
            continue
        if str(step.get("role") or "").lower() != "source":
            continue
        if str(step.get("operator_id") or "") != "seatunnel.source.Jdbc":
            continue
        attrs = step.get("attributes")
        if isinstance(attrs, dict):
            q = str(attrs.get("query") or "").strip()
            if q:
                return q
    return None


def _max_level(levels: list[str]) -> str:
    rank = max((_SENSITIVITY_RANK.get(lv.upper(), 1) for lv in levels if lv), default=1)
    return _RANK_TO_LEVEL.get(rank, "L1")


def _infer_expression_type(
    expr: exp.Expression, col_metas: list[dict[str, Any]]
) -> str:
    if isinstance(expr, exp.Column):
        return str((col_metas[0].get("type") if col_metas else None) or "VARCHAR")
    if isinstance(expr, exp.Count):
        return "BIGINT"
    if isinstance(expr, exp.Avg):
        return "DOUBLE"
    if isinstance(expr, exp.Sum):
        if col_metas:
            raw_type = str(col_metas[0].get("type") or "")
            fam = classify_sql_type(raw_type)
            if fam == "integer":
                return "BIGINT"
            if fam in ("decimal", "float"):
                return raw_type
        return "DECIMAL(18,2)"
    if isinstance(expr, (exp.Min, exp.Max)):
        if col_metas and col_metas[0].get("type"):
            return str(col_metas[0]["type"])
        return "VARCHAR"
    if isinstance(expr, exp.Cast) and expr.to is not None:
        return expr.to.sql()
    if len(col_metas) == 1 and col_metas[0].get("type"):
        return str(col_metas[0]["type"])
    return "VARCHAR"


def extract_jdbc_query_schema(
    query: str,
    source: EndpointContext,
) -> QuerySchemaResult:
    """解析并校验受控 JDBC 源查询，返回与 EndpointContext.column_map 同构的虚拟 Schema。"""
    clean_sql = (query or "").strip().rstrip(";").strip()
    if not clean_sql:
        return QuerySchemaResult(errors=["源查询 SQL 为空"])

    allowed_tables = {t.strip() for t in source.table_names if t and t.strip()}
    if not allowed_tables:
        return QuerySchemaResult(errors=["源端缺少元数据探查表白名单，无法校验源查询"])

    dialect = _DIALECT_MAP.get(str(source.type or "").lower())

    # 1) 复用只读 SQL 安全网关：确保单条只读 SELECT 且所有引用表都在源端探查白名单中
    guard = validate_readonly_sql(
        clean_sql,
        allowed_tables=allowed_tables,
        max_rows=10_000_000,
        dialect=dialect,
    )
    if not guard.allowed:
        return QuerySchemaResult(
            errors=[f"源查询未通过只读安全校验：{v}" for v in guard.violations]
        )

    try:
        parsed = sqlglot.parse_one(clean_sql, read=dialect)
    except Exception as exc:  # noqa: BLE001
        return QuerySchemaResult(errors=[f"源查询 SQL 解析失败：{exc}"])

    select_node: exp.Select | None = None
    if isinstance(parsed, exp.Select):
        select_node = parsed
    elif isinstance(parsed, exp.Union) and isinstance(parsed.this, exp.Select):
        select_node = parsed.this
    if select_node is None:
        return QuerySchemaResult(errors=["源查询顶层必须是 SELECT 语句"])

    # 2) 构建物理表清单与别名映射（跳过 CTE 名称）
    cte_names: set[str] = set()
    for cte in parsed.find_all(exp.CTE):
        alias = cte.alias
        if alias:
            cte_names.add(alias.lower())

    canonical_tables = {t.lower(): t for t in allowed_tables}
    alias_to_table: dict[str, str] = {}
    referenced_tables: list[str] = []
    seen_tables: set[str] = set()

    for tbl in parsed.find_all(exp.Table):
        raw_name = (tbl.name or "").strip()
        if not raw_name or raw_name.lower() in cte_names:
            continue
        real_table = canonical_tables.get(raw_name.lower())
        if real_table is None:
            return QuerySchemaResult(errors=[f"源查询引用的表 {raw_name} 不在源端探查结果中"])
        if real_table not in seen_tables:
            seen_tables.add(real_table)
            referenced_tables.append(real_table)
        alias_to_table[raw_name.lower()] = real_table
        if tbl.alias:
            alias_to_table[tbl.alias.lower()] = real_table

    if not referenced_tables:
        return QuerySchemaResult(errors=["源查询未引用任何已探查的物理源表"])

    # 为每个引用表构建大小写不敏感列索引
    table_col_maps: dict[str, dict[str, dict[str, Any]]] = {}
    table_col_lower: dict[str, dict[str, dict[str, Any]]] = {}
    for tbl_name in referenced_tables:
        cmap = source.column_map(tbl_name)
        table_col_maps[tbl_name] = cmap
        table_col_lower[tbl_name] = {k.lower(): v for k, v in cmap.items()}

    def _resolve_col(col: exp.Column) -> tuple[dict[str, Any] | None, str | None]:
        col_name = (col.name or "").strip()
        if not col_name:
            return None, "源查询包含空列引用"
        qualifier = (col.table or "").strip().lower()
        if qualifier:
            if qualifier in cte_names:
                return {"name": col_name, "type": "VARCHAR", "level": "L1"}, None
            real_tbl = alias_to_table.get(qualifier)
            if real_tbl is None:
                return None, f"源查询引用了未知表别名 {col.table}.{col_name}"
            meta = table_col_lower[real_tbl].get(col_name.lower())
            if meta is None:
                return None, f"源字段 {col_name} 不存在于表 {real_tbl}"
            return meta, None

        for tbl_name in referenced_tables:
            meta = table_col_lower[tbl_name].get(col_name.lower())
            if meta is not None:
                return meta, None
        joined = "、".join(referenced_tables)
        return None, f"源字段 {col_name} 不存在于引用表（{joined}）"

    has_join = parsed.find(exp.Join) is not None
    has_agg = (
        parsed.find(exp.Group) is not None
        or parsed.find(exp.AggFunc) is not None
        or parsed.find(exp.Window) is not None
    )
    has_alias_expr = False

    errors: list[str] = []
    columns: dict[str, dict[str, Any]] = {}

    for proj in select_node.expressions:
        # 处理 SELECT * 或 table.*
        if isinstance(proj, exp.Star) or (
            isinstance(proj, exp.Column) and isinstance(proj.this, exp.Star)
        ):
            if len(referenced_tables) == 1:
                for cname, cmeta in table_col_maps[referenced_tables[0]].items():
                    columns[cname] = dict(cmeta)
                continue
            errors.append("多表源查询禁止使用 SELECT *，请显式列出输出字段与别名")
            continue

        if isinstance(proj, exp.Alias):
            out_name = proj.alias.strip()
            inner = proj.this
            if not isinstance(inner, exp.Column) or out_name != inner.name:
                has_alias_expr = True
        elif isinstance(proj, exp.Column):
            out_name = proj.name.strip()
            inner = proj
        else:
            errors.append(f"源查询表达式 {proj.sql()} 缺少明确别名（请使用 AS 指定输出列名）")
            continue

        if not out_name:
            errors.append("源查询包含空别名的输出列")
            continue

        ref_metas: list[dict[str, Any]] = []
        proj_failed = False
        for col_ref in inner.find_all(exp.Column):
            if isinstance(col_ref.this, exp.Star):
                continue
            meta, err = _resolve_col(col_ref)
            if err is not None:
                errors.append(err)
                proj_failed = True
            elif meta is not None:
                ref_metas.append(meta)

        if proj_failed:
            continue

        inferred_type = _infer_expression_type(inner, ref_metas)
        inferred_level = _max_level([str(m.get("level") or "L1") for m in ref_metas])
        columns[out_name] = {
            "name": out_name,
            "type": inferred_type,
            "level": inferred_level,
        }

    is_multi_or_agg = bool(
        len(referenced_tables) > 1 or has_join or has_agg or has_alias_expr
    )
    return QuerySchemaResult(
        columns=columns,
        referenced_tables=referenced_tables,
        is_multi_table_or_aggregate=is_multi_or_agg,
        errors=errors,
    )
