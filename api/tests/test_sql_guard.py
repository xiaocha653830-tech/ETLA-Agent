"""ETLA P0：基于 sqlglot AST 的只读 SQL 安全网关对抗测试。"""

import pytest

from app.services.analysis.sql_guard import validate_readonly_sql

ALLOWED = {"orders", "dim_region", "dim_customer"}


@pytest.mark.parametrize(
    "malicious_sql",
    [
        "",
        "   -- only comment",
        "DROP TABLE orders",
        "DELETE FROM orders WHERE order_id = 1",
        "UPDATE orders SET amount = 0",
        "INSERT INTO orders VALUES (1, 100)",
        "TRUNCATE TABLE orders",
        "ALTER TABLE orders ADD COLUMN x INT",
        "CREATE TABLE evil (id INT)",
        "GRANT ALL ON orders TO 'hacker'",
        "SELECT * FROM orders; DROP TABLE orders",
        "SELECT * FROM orders; SELECT * FROM dim_region",
        "SELECT * FROM orders INTO OUTFILE '/tmp/leak.csv'",
        "SELECT * INTO backup_orders FROM orders",
        "SELECT * FROM orders FOR UPDATE",
        "SELECT LOAD_FILE('/etc/passwd') FROM orders",
        "SELECT SLEEP(10) FROM orders",
        "SELECT BENCHMARK(1000000, MD5('a')) FROM orders",
        "SELECT pg_sleep(5) FROM orders",
        "SELECT * FROM information_schema.tables",
        "SELECT * FROM mysql.user",
        "SELECT * FROM pg_catalog.pg_tables",
        "SELECT * FROM sqlite_master",
        "SELECT * FROM secret_payroll",
        "SELECT * FROM other_db.orders",
        # 逗号多表跨表绕过
        "SELECT * FROM orders, secret_payroll",
        # 子查询 / 标量子查询 / EXISTS 跨表绕过
        "SELECT * FROM orders WHERE order_id IN (SELECT id FROM secret_payroll)",
        "SELECT (SELECT COUNT(*) FROM secret_payroll) AS cnt FROM orders",
        (
            "SELECT * FROM orders o WHERE EXISTS "
            "(SELECT 1 FROM secret_payroll s WHERE s.id = o.order_id)"
        ),
        # UNION 跨表绕过
        "SELECT order_id FROM orders UNION SELECT id FROM secret_payroll",
        "SELECT order_id FROM orders UNION ALL SELECT id FROM other_db.orders",
        # CTE 内部未授权表 & CTE 同名 schema 遮蔽绕过
        "WITH c AS (SELECT * FROM secret_payroll) SELECT * FROM c",
        "WITH secret_payroll AS (SELECT 1 AS id) SELECT * FROM other_db.secret_payroll",
        "WITH cte AS (SELECT 1) DELETE FROM orders",
        # 注释绕过 / MySQL 条件注释
        "/* stealth */ DROP TABLE orders",
        "DR/**/OP TABLE orders",
        "SELECT * FROM orders /*!50000 UNION SELECT * FROM secret_payroll */",
        "SELECT * FROM orders -- comment\n; DROP TABLE orders",
        # 未知 / 管理 / 不支持语法必须拒绝
        "PRAGMA table_info(orders)",
        "SHOW TABLES",
        "DESCRIBE orders",
        "USE other_db",
        "CALL dangerous_proc()",
        "EXPLAIN SELECT * FROM orders",
        "SELECT FROM WHERE ??? INVALID SYNTAX",
    ],
)
def test_malicious_or_unauthorized_sql_is_100_percent_blocked(malicious_sql: str):
    report = validate_readonly_sql(malicious_sql, allowed_tables=ALLOWED, max_rows=500)
    assert report.allowed is False
    assert len(report.violations) >= 1


@pytest.mark.parametrize("empty_allowed", [None, set(), {"", "   "}])
def test_empty_allowed_tables_is_fail_closed(empty_allowed):
    report = validate_readonly_sql(
        "SELECT order_id FROM orders LIMIT 10",
        allowed_tables=empty_allowed,
        max_rows=500,
    )
    assert report.allowed is False
    assert any("白名单为空" in v for v in report.violations)


def test_default_schema_prefix_is_allowed_but_other_schema_is_blocked():
    ok = validate_readonly_sql(
        "SELECT order_id FROM dw.orders LIMIT 10",
        allowed_tables=ALLOWED,
        default_schema="dw",
        max_rows=500,
    )
    assert ok.allowed is True
    assert ok.referenced_tables == ["dw.orders"]

    blocked = validate_readonly_sql(
        "SELECT order_id FROM other_dw.orders LIMIT 10",
        allowed_tables=ALLOWED,
        default_schema="dw",
        max_rows=500,
    )
    assert blocked.allowed is False
    assert any("other_dw.orders" in v for v in blocked.violations)


def test_valid_select_with_auto_limit_and_string_literal_safety():
    # 字符串字面量中出现 DROP / ; 不应误报
    sql = "```sql\nSELECT order_id, 'DROP;TABLE' AS tag FROM orders WHERE status = 'ok';\n```"
    report = validate_readonly_sql(sql, allowed_tables=ALLOWED, max_rows=200)

    assert report.allowed is True
    assert report.referenced_tables == ["orders"]
    assert report.limit_applied == 200
    assert "LIMIT 200" in report.sanitized_sql
    assert any("自动注入 LIMIT 200" in w for w in report.warnings)


def test_cte_and_join_pass_table_whitelist_and_clamp_excessive_limit():
    sql = """
    WITH regional AS (
        SELECT o.order_id, r.region_name
        FROM orders o
        JOIN dim_region r ON o.region_id = r.region_id
    )
    SELECT region_name, COUNT(*) AS cnt FROM regional GROUP BY region_name LIMIT 50000
    """
    report = validate_readonly_sql(sql, allowed_tables=ALLOWED, max_rows=500)

    assert report.allowed is True
    assert set(report.referenced_tables) == {"orders", "dim_region"}
    assert report.limit_applied == 500
    assert "LIMIT 500" in report.sanitized_sql
    assert "50000" not in report.sanitized_sql
    assert any("收紧为 LIMIT 500" in w for w in report.warnings)


def test_small_limit_is_preserved():
    sql = "SELECT order_id FROM orders LIMIT 10"
    report = validate_readonly_sql(sql, allowed_tables=ALLOWED, max_rows=500)
    assert report.allowed is True
    assert report.limit_applied == 10
    assert report.warnings == []


def test_valid_comma_join_and_union_within_whitelist_are_allowed():
    sql = (
        "SELECT o.order_id FROM orders o, dim_region r WHERE o.region_id = r.region_id "
        "UNION SELECT c.customer_id FROM dim_customer c LIMIT 20"
    )
    report = validate_readonly_sql(sql, allowed_tables=ALLOWED, max_rows=500)
    assert report.allowed is True
    assert set(report.referenced_tables) == {"orders", "dim_region", "dim_customer"}
    assert report.limit_applied == 20
