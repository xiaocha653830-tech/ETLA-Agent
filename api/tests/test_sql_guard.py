"""ETLA P1：6 层只读 SQL 安全网关对抗测试（20+ 注入/越权/限流用例）。"""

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
        "WITH cte AS (SELECT 1) DELETE FROM orders",
        "PRAGMA table_info(orders)",
        "/* stealth */ DROP TABLE orders",
    ],
)
def test_malicious_or_unauthorized_sql_is_100_percent_blocked(malicious_sql: str):
    report = validate_readonly_sql(malicious_sql, allowed_tables=ALLOWED, max_rows=500)
    assert report.allowed is False
    assert len(report.violations) >= 1


def test_valid_select_with_auto_limit_and_string_literal_safety():
    # 字符串字面量中出现 DROP / ; 不应误报
    sql = "```sql\nSELECT order_id, 'DROP;TABLE' AS tag FROM orders WHERE status = 'ok';\n```"
    report = validate_readonly_sql(sql, allowed_tables=ALLOWED, max_rows=200)

    assert report.allowed is True
    assert report.referenced_tables == ["orders"]
    assert report.limit_applied == 200
    assert report.sanitized_sql.endswith("LIMIT 200")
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
