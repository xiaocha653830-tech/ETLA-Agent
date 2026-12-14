"""基于 SQL AST（sqlglot）的确定性只读 SQL 安全网关（ETLA P0 安全加固）。

所有安全判定 100% 基于 AST 确定性执行，绝不依赖正则表达式或 LLM 自觉：
  L1 语法与单语句门禁：使用 sqlglot 解析，拒绝空 SQL、多语句、条件注释、任何解析失败
     或未知/不支持语法（如 exp.Command）；
  L2 语句类型与危险操作拦截：顶层仅允许 SELECT / 集合查询（UNION / INTERSECT / EXCEPT），
     遍历整棵 AST 严禁任何写/DDL/DCL/锁/INTO/危险函数；
  L3 完整表引用提取与强制白名单：覆盖 FROM、JOIN、逗号多表、CTE、子查询、标量子查询、
     UNION、Schema 前缀；禁用系统元数据 schema；空白名单一律 fail-closed 拒绝；
  L4 AST 级强制 LIMIT 注入或收紧，并通过 AST 重新渲染标准化 SQL（天然剥离注释）；
  L5/L6（位于 executor.py）：EXPLAIN 预检 + 分方言只读事务与超时 fail-closed + PII 脱敏。
"""

from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass, field

import sqlglot
from sqlglot import exp
from sqlglot.errors import ErrorLevel, ParseError, TokenError

# 严禁在只读分析 SQL 中出现的危险函数（DoS / 文件读写 / 命令执行 / 外部连接）
_FORBIDDEN_FUNCTIONS = frozenset(
    {
        "SLEEP",
        "BENCHMARK",
        "PG_SLEEP",
        "PG_SLEEP_FOR",
        "PG_SLEEP_UNTIL",
        "WAITFOR",
        "LOAD_FILE",
        "XP_CMDSHELL",
        "PG_READ_FILE",
        "PG_READ_BINARY_FILE",
        "PG_WRITE_FILE",
        "PG_LS_DIR",
        "PG_STAT_FILE",
        "LO_IMPORT",
        "LO_EXPORT",
        "DBLINK",
        "DBLINK_EXEC",
        "DBLINK_CONNECT",
        "QUERY_TO_XML",
        "PG_TERMINATE_BACKEND",
        "PG_CANCEL_BACKEND",
        "SYSTEM",
        "READ_CSV",
        "READ_PARQUET",
        "READ_JSON",
        "FILE",
        "URL",
        "S3",
        "HDFS",
        "MYSQL",
        "POSTGRES",
    }
)

# 严禁访问的系统元数据 schema / 系统表
_FORBIDDEN_SCHEMAS = frozenset(
    {
        "information_schema",
        "mysql",
        "performance_schema",
        "pg_catalog",
        "pg_toast",
        "sys",
        "sqlite_master",
        "sqlite_schema",
        "sqlite_temp_master",
        "sqlite_temp_schema",
    }
)

# 严禁出现在整棵 AST 中的任何写/DDL/DCL/事务/管理/未知命令节点类型
_FORBIDDEN_NODE_TYPES: tuple[type[exp.Expression], ...] = tuple(
    cls
    for cls in (
        getattr(exp, "Insert", None),
        getattr(exp, "Update", None),
        getattr(exp, "Delete", None),
        getattr(exp, "Drop", None),
        getattr(exp, "Alter", None),
        getattr(exp, "Create", None),
        getattr(exp, "Merge", None),
        getattr(exp, "Command", None),
        getattr(exp, "Set", None),
        getattr(exp, "Commit", None),
        getattr(exp, "Rollback", None),
        getattr(exp, "Transaction", None),
        getattr(exp, "Grant", None),
        getattr(exp, "Revoke", None),
        getattr(exp, "Copy", None),
        getattr(exp, "LoadData", None),
        getattr(exp, "Lock", None),
        getattr(exp, "Pragma", None),
        getattr(exp, "Attach", None),
        getattr(exp, "Detach", None),
        getattr(exp, "Into", None),
        getattr(exp, "TruncateTable", None),
        getattr(exp, "Show", None),
        getattr(exp, "Describe", None),
        getattr(exp, "Use", None),
        getattr(exp, "Kill", None),
        getattr(exp, "Analyze", None),
        getattr(exp, "Refresh", None),
        getattr(exp, "Cache", None),
        getattr(exp, "Uncache", None),
        getattr(exp, "Explain", None),
    )
    if cls is not None
)

_ALLOWED_QUERY_TYPES: tuple[type[exp.Expression], ...] = tuple(
    cls
    for cls in (
        getattr(exp, "Select", None),
        getattr(exp, "Union", None),
        getattr(exp, "Intersect", None),
        getattr(exp, "Except", None),
    )
    if cls is not None
)

_DIALECT_MAP: dict[str, str] = {
    "mysql": "mysql",
    "doris": "mysql",
    "postgresql": "postgres",
    "postgres": "postgres",
    "sqlite": "sqlite",
    "oracle": "oracle",
    "clickhouse": "clickhouse",
}

_FENCE_RE = re.compile(r"^```[A-Za-z0-9_-]*\s*|\s*```$", re.MULTILINE)
# MySQL 条件注释 /*!...*/ 或 /*+ ... */ 可能触发可执行语句或绕过
_MYSQL_EXEC_COMMENT_RE = re.compile(r"/\*!")


@dataclass(frozen=True)
class SqlGuardReport:
    allowed: bool
    sanitized_sql: str
    sql_sha256: str
    referenced_tables: list[str] = field(default_factory=list)
    limit_applied: int = 0
    violations: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)

    def as_dict(self) -> dict:
        return {
            "allowed": self.allowed,
            "sql_sha256": self.sql_sha256,
            "referenced_tables": self.referenced_tables,
            "limit_applied": self.limit_applied,
            "violations": self.violations,
            "warnings": self.warnings,
        }


def _strip_fences(raw_sql: str) -> str:
    text = (raw_sql or "").strip()
    if text.startswith("```"):
        text = _FENCE_RE.sub("", text).strip()
    return text


def _normalize_dialect(dialect: str | None) -> str | None:
    if not dialect:
        return None
    key = dialect.strip().lower()
    for prefix, mapped in _DIALECT_MAP.items():
        if prefix in key:
            return mapped
    return None


def _table_full_name(table: exp.Table) -> str:
    parts = [p for p in (table.catalog, table.db, table.name) if p]
    return ".".join(parts)


def _collect_referenced_tables(stmt: exp.Expression) -> list[str]:
    """基于 AST 完整提取所有物理表引用，准确区分 CTE 临时表与物理表。

    规则：
    - 仅当表引用**不带 schema / catalog 前缀**且命中已声明 CTE 名时，视为 CTE 临时表；
    - 任何带 schema / catalog 前缀的表（即使与 CTE 同名）一律视为物理表引用，防止遮蔽绕过；
    - 覆盖 FROM、JOIN、逗号多表、CTE 内部、子查询、WHERE/SELECT 嵌套子查询、UNION 等所有位置。
    """
    cte_names: set[str] = set()
    for cte in stmt.find_all(exp.CTE):
        alias = cte.alias_or_name
        if alias:
            cte_names.add(alias.lower())

    tables: list[str] = []
    seen: set[str] = set()
    for table in stmt.find_all(exp.Table):
        if not table.name:
            continue
        has_qualifier = bool(table.db or table.catalog)
        if not has_qualifier and table.name.lower() in cte_names:
            continue
        full_name = _table_full_name(table)
        lower = full_name.lower()
        if lower not in seen:
            seen.add(lower)
            tables.append(full_name)
    return tables


def _check_query_branches(node: exp.Expression) -> list[str]:
    """递归校验顶层及所有集合运算分支均为只读查询节点。"""
    if isinstance(node, exp.Select):
        return []
    if isinstance(node, (exp.Union, exp.Intersect, exp.Except)):
        errors: list[str] = []
        if node.this is not None:
            errors.extend(_check_query_branches(node.this))
        if node.expression is not None:
            errors.extend(_check_query_branches(node.expression))
        return errors
    return [f"L2 拦截：不支持的顶层查询节点类型 {node.__class__.__name__}"]


def _find_forbidden_functions(stmt: exp.Expression) -> list[str]:
    found: list[str] = []
    for func in stmt.find_all(exp.Func):
        candidates = {
            func.sql_name().upper(),
            func.__class__.__name__.upper(),
        }
        if isinstance(func, exp.Anonymous) and func.name:
            candidates.add(func.name.upper())
        hit = candidates & _FORBIDDEN_FUNCTIONS
        if hit:
            found.append(sorted(hit)[0])
    return found


def _enforce_ast_limit(
    stmt: exp.Expression, max_rows: int
) -> tuple[exp.Expression, int, str | None]:
    """在顶层查询 AST 上注入或收紧 LIMIT。"""
    limit_node = stmt.args.get("limit")
    if limit_node is None:
        stmt.set("limit", exp.Limit(expression=exp.Literal.number(max_rows)))
        return stmt, max_rows, f"未显式指定 LIMIT，已自动注入 LIMIT {max_rows}"

    limit_expr = limit_node.expression if isinstance(limit_node, exp.Limit) else None
    declared: int | None = None
    if isinstance(limit_expr, exp.Literal) and limit_expr.is_number:
        try:
            declared = int(float(limit_expr.this))
        except ValueError:
            declared = None

    if declared is None or declared > max_rows or declared <= 0:
        stmt.set("limit", exp.Limit(expression=exp.Literal.number(max_rows)))
        label = str(declared) if declared is not None else "非常量"
        return stmt, max_rows, f"原 LIMIT {label} 超出或不符合安全上限，已收紧为 LIMIT {max_rows}"

    return stmt, declared, None


def validate_readonly_sql(
    raw_sql: str,
    *,
    allowed_tables: set[str] | None = None,
    max_rows: int = 500,
    dialect: str | None = None,
    default_schema: str | None = None,
) -> SqlGuardReport:
    """对输入 SQL 执行基于 AST 的 L1–L4 确定性只读安全校验与 LIMIT 改写。"""
    sql_text = _strip_fences(raw_sql)
    sha = hashlib.sha256(sql_text.encode("utf-8")).hexdigest()

    if not sql_text:
        return SqlGuardReport(
            allowed=False,
            sanitized_sql="",
            sql_sha256=sha,
            violations=["L1 拦截：SQL 为空"],
        )

    # 拦截 MySQL 可执行条件注释 /*! ... */
    if _MYSQL_EXEC_COMMENT_RE.search(sql_text):
        return SqlGuardReport(
            allowed=False,
            sanitized_sql="",
            sql_sha256=sha,
            violations=["L1 拦截：禁止使用 MySQL 可执行条件注释（/*!...*/）"],
        )

    sqlglot_dialect = _normalize_dialect(dialect)
    try:
        parsed_list = sqlglot.parse(
            sql_text, read=sqlglot_dialect, error_level=ErrorLevel.RAISE
        )
    except (ParseError, TokenError) as exc:
        return SqlGuardReport(
            allowed=False,
            sanitized_sql="",
            sql_sha256=sha,
            violations=[f"L1 拦截：SQL 语法解析失败或包含不支持语法（{exc.__class__.__name__}）"],
        )

    statements = [s for s in parsed_list if s is not None]
    if not statements:
        return SqlGuardReport(
            allowed=False,
            sanitized_sql="",
            sql_sha256=sha,
            violations=["L1 拦截：SQL 仅包含注释或空白"],
        )

    if len(statements) > 1:
        return SqlGuardReport(
            allowed=False,
            sanitized_sql="",
            sql_sha256=sha,
            violations=["L1 拦截：检测到多语句查询，只读分析仅允许单条 SELECT 语句"],
        )

    stmt = statements[0]
    violations: list[str] = []
    warnings: list[str] = []

    # L2：顶层必须为 SELECT 或集合查询（UNION / INTERSECT / EXCEPT）
    if not isinstance(stmt, _ALLOWED_QUERY_TYPES):
        violations.append(
            f"L2 拦截：顶层语句类型为 {stmt.__class__.__name__}，仅允许只读 SELECT 查询"
        )
    else:
        violations.extend(_check_query_branches(stmt))

    # L2：整棵 AST 禁止出现写/DDL/DCL/未知命令（exp.Command）/锁/INTO
    for node in stmt.walk():
        if isinstance(node, _FORBIDDEN_NODE_TYPES):
            violations.append(
                f"L2 拦截：AST 检测到禁止操作或未知语法节点 {node.__class__.__name__}"
            )
            break
        if isinstance(node, exp.Select):
            if node.args.get("into") is not None:
                violations.append("L2 拦截：禁止使用 SELECT INTO 语句")
                break
            if node.args.get("locks"):
                violations.append("L2 拦截：禁止使用 FOR UPDATE / LOCK IN SHARE MODE 行锁查询")
                break

    # L2：危险函数拦截
    bad_funcs = _find_forbidden_functions(stmt)
    if bad_funcs:
        violations.append(f"L2 拦截：包含禁止危险函数 {', '.join(sorted(set(bad_funcs)))}")

    # L3：完整提取表引用并执行强制白名单校验（fail-closed：空白名单一律拒绝）
    referenced_tables = _collect_referenced_tables(stmt)

    if allowed_tables is None or len({t.strip() for t in allowed_tables if t and t.strip()}) == 0:
        violations.append("L3 拦截：授权表白名单为空，拒绝执行任何查询（fail-closed）")
    else:
        allowed_lower = {t.strip().lower() for t in allowed_tables if t and t.strip()}
        schema_prefix = default_schema.strip().lower() if default_schema else None

        for tbl in referenced_tables:
            lower_tbl = tbl.lower()
            parts = lower_tbl.split(".")
            if any(part in _FORBIDDEN_SCHEMAS for part in parts):
                violations.append(f"L3 拦截：禁止访问系统元数据表 {tbl}")
                continue
            if lower_tbl in allowed_lower:
                continue
            # 若数据源配置了显式 default_schema，仅允许 default_schema.<table> 且 <table> 在白名单内
            if (
                schema_prefix
                and len(parts) == 2
                and parts[0] == schema_prefix
                and parts[1] in allowed_lower
            ):
                continue
            violations.append(f"L3 拦截：表 {tbl} 不在当前数据源授权表白名单内")

    if violations:
        return SqlGuardReport(
            allowed=False,
            sanitized_sql="",
            sql_sha256=sha,
            referenced_tables=referenced_tables,
            violations=violations,
        )

    # L4：AST 级强制 LIMIT 注入 / 收紧，并重新序列化（天然清除所有注释）
    stmt, limit_applied, limit_warn = _enforce_ast_limit(stmt, max_rows)
    if limit_warn:
        warnings.append(limit_warn)

    sanitized = stmt.sql(dialect=sqlglot_dialect)
    return SqlGuardReport(
        allowed=True,
        sanitized_sql=sanitized,
        sql_sha256=hashlib.sha256(sanitized.encode("utf-8")).hexdigest(),
        referenced_tables=referenced_tables,
        limit_applied=limit_applied,
        violations=[],
        warnings=warnings,
    )
