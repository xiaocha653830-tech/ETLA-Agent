"""6 层确定性只读 SQL 安全网关（ETLA P1）。

所有安全判定 100% 确定性执行，绝不依赖 LLM 提示词自觉：
  L1 多语句拦截（去注释/引号后禁止任何剩余分号）
  L2 语句类型白名单（仅允许 SELECT 或 WITH ... SELECT）+ 禁用写/DDL/文件/DoS 关键字
  L3 系统元数据 schema 禁用 + 表白名单校验（兼容 CTE 临时表名）
  L4 强制 LIMIT 上限注入或收紧（防全表拉爆内存）
  L5/L6（位于 executor.py）：数据库 EXPLAIN 预检 + 只读事务/会话 + 语句超时 + PII 脱敏
"""

import hashlib
import re
from dataclasses import dataclass, field

# 严禁出现在只读分析 SQL 中的写/DDL/管理/文件/DoS 关键字或函数名
_FORBIDDEN_TOKENS = frozenset(
    {
        "INSERT",
        "UPDATE",
        "DELETE",
        "DROP",
        "ALTER",
        "TRUNCATE",
        "CREATE",
        "REPLACE",
        "MERGE",
        "GRANT",
        "REVOKE",
        "CALL",
        "EXEC",
        "EXECUTE",
        "COPY",
        "LOAD",
        "OUTFILE",
        "DUMPFILE",
        "INFILE",
        "INTO",
        "SET",
        "LOCK",
        "UNLOCK",
        "COMMIT",
        "ROLLBACK",
        "SAVEPOINT",
        "PRAGMA",
        "ATTACH",
        "DETACH",
        "VACUUM",
        "REINDEX",
        "SLEEP",
        "BENCHMARK",
        "PG_SLEEP",
        "WAITFOR",
        "LOAD_FILE",
        "XP_CMDSHELL",
        "SHUTDOWN",
        "KILL",
    }
)

# 严禁查询的系统元数据 schema / 系统表
_FORBIDDEN_SCHEMAS = frozenset(
    {
        "information_schema",
        "mysql",
        "performance_schema",
        "pg_catalog",
        "sys",
        "sqlite_master",
        "sqlite_schema",
    }
)

_FENCE_RE = re.compile(r"^```[A-Za-z0-9_-]*\s*|\s*```$", re.MULTILINE)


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


@dataclass(frozen=True)
class _Token:
    kind: str  # WORD | IDENT | STRING | NUMBER | PUNCT
    value: str
    start: int
    end: int

    @property
    def upper(self) -> str:
        return self.value.upper()


def _strip_fences(raw_sql: str) -> str:
    text = (raw_sql or "").strip()
    if text.startswith("```"):
        text = _FENCE_RE.sub("", text).strip()
    return text


def _tokenize(sql: str) -> tuple[list[_Token], str]:
    """词法扫描：剥离注释，保留位置映射，准确区分字符串字面量与标识符。"""
    tokens: list[_Token] = []
    cleaned_chars: list[str] = []
    i = 0
    n = len(sql)

    while i < n:
        ch = sql[i]

        # 单行注释 -- 或 #
        if (ch == "-" and i + 1 < n and sql[i + 1] == "-") or ch == "#":
            start = i
            i += 2 if ch == "-" else 1
            while i < n and sql[i] != "\n":
                i += 1
            cleaned_chars.append(" " * (i - start))
            continue

        # 块注释 /* ... */
        if ch == "/" and i + 1 < n and sql[i + 1] == "*":
            start = i
            i += 2
            while i + 1 < n and not (sql[i] == "*" and sql[i + 1] == "/"):
                i += 1
            i = min(n, i + 2)
            cleaned_chars.append(" " * (i - start))
            continue

        # 空白
        if ch.isspace():
            cleaned_chars.append(ch)
            i += 1
            continue

        # 单引号字符串字面量（内部关键字不视为 SQL 指令）
        if ch == "'":
            start = i
            i += 1
            while i < n:
                if sql[i] == "'" and i + 1 < n and sql[i + 1] == "'":
                    i += 2
                    continue
                if sql[i] == "\\" and i + 1 < n:
                    i += 2
                    continue
                if sql[i] == "'":
                    i += 1
                    break
                i += 1
            lit = sql[start:i]
            cleaned_chars.append(lit)
            tokens.append(_Token("STRING", lit, start, i))
            continue

        # 反引号或双引号标识符
        if ch in ("`", '"'):
            quote = ch
            start = i
            i += 1
            while i < n and sql[i] != quote:
                i += 1
            if i < n:
                i += 1
            raw_ident = sql[start:i]
            cleaned_chars.append(raw_ident)
            tokens.append(_Token("IDENT", raw_ident[1:-1], start, i))
            continue

        # 数字
        if ch.isdigit():
            start = i
            while i < n and (sql[i].isdigit() or sql[i] == "."):
                i += 1
            num = sql[start:i]
            cleaned_chars.append(num)
            tokens.append(_Token("NUMBER", num, start, i))
            continue

        # 标识符 / 关键字
        if ch.isalpha() or ch == "_":
            start = i
            while i < n and (sql[i].isalnum() or sql[i] in ("_", "$")):
                i += 1
            word = sql[start:i]
            cleaned_chars.append(word)
            tokens.append(_Token("WORD", word, start, i))
            continue

        # 标点符号
        cleaned_chars.append(ch)
        tokens.append(_Token("PUNCT", ch, i, i + 1))
        i += 1

    return tokens, "".join(cleaned_chars)


def _extract_cte_names(tokens: list[_Token]) -> set[str]:
    """识别 ``WITH cte_a AS (...), cte_b AS (...)`` 中声明的临时 CTE 名。"""
    ctes: set[str] = set()
    if not tokens or tokens[0].upper != "WITH":
        return ctes

    depth = 0
    idx = 1
    expect_cte = True
    while idx < len(tokens):
        tok = tokens[idx]
        if tok.kind == "PUNCT" and tok.value == "(":
            depth += 1
        elif tok.kind == "PUNCT" and tok.value == ")":
            depth = max(0, depth - 1)
        elif depth == 0:
            if tok.kind == "WORD" and tok.upper == "RECURSIVE":
                idx += 1
                continue
            if expect_cte and tok.kind in ("WORD", "IDENT"):
                if tok.upper == "SELECT":
                    break
                ctes.add(tok.value.lower())
                expect_cte = False
            elif tok.kind == "PUNCT" and tok.value == ",":
                expect_cte = True
            elif tok.kind == "WORD" and tok.upper == "SELECT":
                break
        idx += 1
    return ctes


def _extract_tables(tokens: list[_Token], cte_names: set[str]) -> list[str]:
    """提取 FROM / JOIN 后引用的表名（支持 schema.table，忽略子查询与 CTE）。"""
    tables: list[str] = []
    idx = 0
    n = len(tokens)
    while idx < n:
        tok = tokens[idx]
        if tok.kind == "WORD" and tok.upper in ("FROM", "JOIN"):
            nxt = idx + 1
            if nxt < n and tokens[nxt].kind in ("WORD", "IDENT"):
                parts = [tokens[nxt].value]
                # 处理 schema.table 或 catalog.schema.table
                cursor = nxt + 1
                while (
                    cursor + 1 < n
                    and tokens[cursor].kind == "PUNCT"
                    and tokens[cursor].value == "."
                    and tokens[cursor + 1].kind in ("WORD", "IDENT")
                ):
                    parts.append(tokens[cursor + 1].value)
                    cursor += 2
                full_name = ".".join(parts)
                if full_name.lower() not in cte_names and full_name not in tables:
                    tables.append(full_name)
                idx = cursor
                continue
        idx += 1
    return tables


def _enforce_limit(
    cleaned_sql: str, tokens: list[_Token], max_rows: int
) -> tuple[str, int, str | None]:
    """在顶层（括号深度 0）检查或注入 LIMIT，确保行数绝不超过 ``max_rows``。"""
    depth = 0
    limit_idx: int | None = None
    for idx, tok in enumerate(tokens):
        if tok.kind == "PUNCT" and tok.value == "(":
            depth += 1
        elif tok.kind == "PUNCT" and tok.value == ")":
            depth = max(0, depth - 1)
        elif depth == 0 and tok.kind == "WORD" and tok.upper == "LIMIT":
            limit_idx = idx

    stripped = cleaned_sql.strip()
    if limit_idx is None:
        return (
            f"{stripped} LIMIT {max_rows}",
            max_rows,
            f"未显式指定 LIMIT，已自动注入 LIMIT {max_rows}",
        )

    # 处理 LIMIT n 或 LIMIT offset, n
    num_tokens: list[_Token] = []
    j = limit_idx + 1
    while j < len(tokens) and len(num_tokens) < 2:
        t = tokens[j]
        if t.kind == "NUMBER":
            num_tokens.append(t)
        elif t.kind == "PUNCT" and t.value == ",":
            pass
        else:
            break
        j += 1

    if not num_tokens:
        return f"{stripped}", max_rows, None

    count_tok = num_tokens[-1]
    try:
        declared = int(float(count_tok.value))
    except ValueError:
        declared = max_rows + 1

    if declared > max_rows or declared <= 0:
        rewritten = (
            cleaned_sql[: count_tok.start] + str(max_rows) + cleaned_sql[count_tok.end :]
        ).strip()
        return (
            rewritten,
            max_rows,
            f"原 LIMIT {declared} 超过安全上限，已收紧为 LIMIT {max_rows}",
        )
    return stripped, declared, None


def validate_readonly_sql(
    raw_sql: str,
    *,
    allowed_tables: set[str] | None = None,
    max_rows: int = 500,
) -> SqlGuardReport:
    """对输入 SQL 执行 L1–L4 确定性只读安全校验与 LIMIT 改写。"""
    sql_text = _strip_fences(raw_sql)
    sha = hashlib.sha256(sql_text.encode("utf-8")).hexdigest()

    if not sql_text:
        return SqlGuardReport(
            allowed=False,
            sanitized_sql="",
            sql_sha256=sha,
            violations=["SQL 为空"],
        )

    tokens, cleaned_sql = _tokenize(sql_text)
    if not tokens:
        return SqlGuardReport(
            allowed=False,
            sanitized_sql="",
            sql_sha256=sha,
            violations=["SQL 仅包含注释或空白"],
        )

    # 允许末尾至多一个分号；剥离后若仍有分号一律按多语句注入拦截
    if tokens[-1].kind == "PUNCT" and tokens[-1].value == ";":
        cut = tokens[-1].start
        cleaned_sql = cleaned_sql[:cut].rstrip()
        tokens = tokens[:-1]

    violations: list[str] = []
    warnings: list[str] = []

    # L1：多语句拦截
    if any(t.kind == "PUNCT" and t.value == ";" for t in tokens):
        violations.append("L1 拦截：检测到多语句分号，只读分析仅允许单条查询")

    # L2：语句类型白名单 + 禁用写/DDL/管理/文件/DoS 关键字
    first = tokens[0].upper if tokens else ""
    if first not in ("SELECT", "WITH"):
        violations.append(f"L2 拦截：首关键字为 {first or '(空)'}，仅允许 SELECT 或 WITH 查询")
    elif first == "WITH" and not any(t.kind == "WORD" and t.upper == "SELECT" for t in tokens):
        violations.append("L2 拦截：WITH 语句未包含 SELECT 主查询")

    for tok in tokens:
        if tok.kind == "WORD" and tok.upper in _FORBIDDEN_TOKENS:
            violations.append(f"L2 拦截：包含禁止关键字或危险函数 {tok.upper}")
            break

    # L3：系统表禁用 + 授权表白名单
    cte_names = _extract_cte_names(tokens)
    referenced_tables = _extract_tables(tokens, cte_names)
    allowed_lower = {t.lower() for t in allowed_tables} if allowed_tables is not None else None

    for tbl in referenced_tables:
        lower_tbl = tbl.lower()
        parts = lower_tbl.split(".")
        if any(part in _FORBIDDEN_SCHEMAS for part in parts):
            violations.append(f"L3 拦截：禁止访问系统元数据表 {tbl}")
            continue
        if allowed_lower is not None:
            # 带 schema 前缀时要求完整匹配，避免通过 other_db.orders 绕过白名单
            if lower_tbl not in allowed_lower:
                violations.append(f"L3 拦截：表 {tbl} 不在当前数据源授权表白名单内")

    if violations:
        return SqlGuardReport(
            allowed=False,
            sanitized_sql="",
            sql_sha256=sha,
            referenced_tables=referenced_tables,
            violations=violations,
        )

    # L4：强制 LIMIT 注入 / 收紧
    sanitized, limit_applied, limit_warn = _enforce_limit(cleaned_sql, tokens, max_rows)
    if limit_warn:
        warnings.append(limit_warn)

    return SqlGuardReport(
        allowed=True,
        sanitized_sql=sanitized,
        sql_sha256=hashlib.sha256(sanitized.encode("utf-8")).hexdigest(),
        referenced_tables=referenced_tables,
        limit_applied=limit_applied,
        violations=[],
        warnings=warnings,
    )
