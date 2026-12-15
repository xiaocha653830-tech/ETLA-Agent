"""ETLA P0：受控只读查询执行器、分方言只读策略 fail-closed、L3/L4 脱敏与审计测试。"""

import uuid

import pytest
from sqlalchemy import create_engine, select, text
from sqlalchemy.exc import OperationalError

from app.core.errors import PermissionDenied
from app.models.audit import AuditRecord
from app.services.analysis import execute_readonly_query
from app.services.analysis.executor import _apply_readonly_session, mask_result_rows
from app.services.audit import (
    EVENT_ANALYSIS_BLOCKED,
    EVENT_ANALYSIS_EXECUTED,
    EVENT_ANALYSIS_TIMEOUT,
)
from app.services.audit_verifier import verify_chain


@pytest.fixture()
def demo_dw_engine():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    with engine.begin() as conn:
        conn.execute(
            text(
                "CREATE TABLE orders ("
                "order_id INTEGER PRIMARY KEY, "
                "region TEXT, "
                "amount REAL, "
                "user_phone TEXT)"
            )
        )
        conn.execute(
            text(
                "INSERT INTO orders VALUES "
                "(1, '华东', 120.5, '13800138001'), "
                "(2, '华南', 250.0, '13900139002'), "
                "(3, '华东', 80.0, '13700137003')"
            )
        )
    yield engine
    engine.dispose()


class _FakeConn:
    def __init__(self, fail_on: str | None = None) -> None:
        self.executed: list[str] = []
        self._fail_on = fail_on

    def execute(self, stmt):
        sql = str(stmt)
        if self._fail_on and self._fail_on in sql:
            raise RuntimeError(f"simulated db failure on {sql}")
        self.executed.append(sql)
        return None


def test_readonly_execution_masks_l3_pii_and_records_audit(
    demo_dw_engine, session_factory
):
    project_id = uuid.uuid4()
    ds_id = uuid.uuid4()

    with session_factory() as db:
        result = execute_readonly_query(
            demo_dw_engine,
            "SELECT order_id, region, amount, user_phone FROM orders ORDER BY order_id",
            allowed_tables={"orders"},
            column_sensitivity={"user_phone": "L3", "region": "L2"},
            max_rows=2,
            run_explain=True,
            audit_db=db,
            actor="user:analyst-1",
            project_id=project_id,
            datasource_id=ds_id,
        )

        assert result.row_count == 2
        assert result.masked_columns == ["user_phone"]
        for row in result.rows:
            assert row["user_phone"] not in ("13800138001", "13900139002")
            assert "*" in str(row["user_phone"])
            assert row["region"] in ("华东", "华南")

        records = list(db.scalars(select(AuditRecord)))
        assert any(r.event_type == EVENT_ANALYSIS_EXECUTED for r in records)
        assert verify_chain(db, trigger="manual").status.value == "verified"


def test_blocked_sql_raises_and_writes_audit_record(demo_dw_engine, session_factory):
    with session_factory() as db:
        with pytest.raises(PermissionDenied, match="拦截"):
            execute_readonly_query(
                demo_dw_engine,
                "DELETE FROM orders",
                allowed_tables={"orders"},
                audit_db=db,
                actor="user:intruder",
                project_id=uuid.uuid4(),
            )
        records = list(db.scalars(select(AuditRecord)))
        assert any(r.event_type == EVENT_ANALYSIS_BLOCKED for r in records)
        assert verify_chain(db, trigger="manual").status.value == "verified"


def test_empty_allowed_tables_is_blocked_and_audited(demo_dw_engine, session_factory):
    with session_factory() as db:
        with pytest.raises(PermissionDenied, match="白名单为空"):
            execute_readonly_query(
                demo_dw_engine,
                "SELECT order_id FROM orders",
                allowed_tables=set(),
                audit_db=db,
                actor="user:analyst-1",
                project_id=uuid.uuid4(),
            )
        records = list(db.scalars(select(AuditRecord)))
        assert any(r.event_type == EVENT_ANALYSIS_BLOCKED for r in records)


@pytest.mark.parametrize(
    ("dialect", "ds_type", "expected_fragments"),
    [
        (
            "postgresql",
            "postgresql",
            ["SET LOCAL TRANSACTION READ ONLY", "SET LOCAL statement_timeout = 15000"],
        ),
        (
            "mysql",
            "mysql",
            ["SET SESSION TRANSACTION READ ONLY", "SET SESSION MAX_EXECUTION_TIME = 15000"],
        ),
        ("mysql", "doris", ["SET SESSION TRANSACTION READ ONLY", "SET SESSION query_timeout = 15"]),
        ("sqlite", None, ["PRAGMA query_only = ON"]),
    ],
)
def test_readonly_session_strategies_by_dialect(dialect, ds_type, expected_fragments):
    conn = _FakeConn()
    applied = _apply_readonly_session(conn, dialect, 15, datasource_type=ds_type)
    for fragment in expected_fragments:
        assert any(fragment in stmt for stmt in applied)


@pytest.mark.parametrize(
    ("dialect", "ds_type", "fail_on"),
    [
        ("postgresql", "postgresql", "statement_timeout"),
        ("mysql", "mysql", "MAX_EXECUTION_TIME"),
        ("mysql", "doris", "query_timeout"),
        ("mysql", "doris", "READ ONLY"),
    ],
)
def test_readonly_or_timeout_setup_failure_is_fail_closed(dialect, ds_type, fail_on):
    conn = _FakeConn(fail_on=fail_on)
    with pytest.raises(PermissionDenied, match="fail-closed"):
        _apply_readonly_session(conn, dialect, 15, datasource_type=ds_type)


def test_unsupported_dialect_is_fail_closed():
    conn = _FakeConn()
    with pytest.raises(PermissionDenied, match="不支持的数据源只读策略"):
        _apply_readonly_session(conn, "unknown_db", 15, datasource_type="unknown_db")


def test_timeout_error_records_timeout_audit_event(session_factory):
    class _TimeoutTrans:
        is_active = True

        def rollback(self):
            self.is_active = False

    class _TimeoutConn:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def begin(self):
            return _TimeoutTrans()

        def execute(self, stmt):
            sql = str(stmt)
            if sql.startswith("PRAGMA"):
                return None
            raise OperationalError(
                sql, {}, Exception("canceling statement due to statement timeout")
            )

    class _TimeoutDialect:
        name = "sqlite"

    class _TimeoutEngine:
        dialect = _TimeoutDialect()

        def connect(self):
            return _TimeoutConn()

    with session_factory() as db:
        with pytest.raises(OperationalError):
            execute_readonly_query(
                _TimeoutEngine(),  # type: ignore[arg-type]
                "SELECT order_id FROM orders",
                allowed_tables={"orders"},
                run_explain=False,
                audit_db=db,
                actor="user:analyst-1",
                project_id=uuid.uuid4(),
            )
        records = list(db.scalars(select(AuditRecord)))
        assert any(r.event_type == EVENT_ANALYSIS_TIMEOUT for r in records)


def test_mask_result_rows_propagates_sensitivity_across_sql_alias_and_expressions():
    # 1) 简单字段别名：SELECT user_phone AS contact FROM orders
    #    即使样例值不满足手机号正则，也必须通过 AST 投影血缘继承 L3 脱敏
    sql_alias = "SELECT order_id, region, user_phone AS contact FROM orders"
    rows = [
        {"order_id": 1, "region": "华东", "contact": "internal-contact-001"},
        {"order_id": 2, "region": "华南", "contact": "internal-contact-002"},
    ]
    masked, masked_cols = mask_result_rows(
        ["order_id", "region", "contact"],
        rows,
        column_sensitivity={"order_id": "L1", "region": "L2", "user_phone": "L3"},
        sql=sql_alias,
        dialect="mysql",
    )
    assert masked_cols == ["contact"]
    assert all(r["contact"] != "internal-contact-001" and "*" in str(r["contact"]) for r in masked)
    # 普通字段正常展示
    assert masked[0]["region"] == "华东"
    assert masked[0]["order_id"] == 1

    # 2) 引用敏感列的表达式：CONCAT('tel:', user_phone) AS contact_expr 必须继承脱敏，
    #    同时纯数值聚合 SUM(amount) AS total_amount 保持正常数值展示
    sql_expr = (
        "SELECT region, CONCAT('tel:', user_phone) AS contact_expr, "
        "SUM(amount) AS total_amount FROM orders GROUP BY region, user_phone"
    )
    expr_rows = [
        {"region": "华东", "contact_expr": "tel:abc", "total_amount": 300.0},
    ]
    masked_expr, masked_expr_cols = mask_result_rows(
        ["region", "contact_expr", "total_amount"],
        expr_rows,
        column_sensitivity={"region": "L2", "user_phone": "L3", "amount": "L2"},
        sql=sql_expr,
        dialect="mysql",
    )
    assert masked_expr_cols == ["contact_expr"]
    assert "*" in str(masked_expr[0]["contact_expr"])
    assert masked_expr[0]["total_amount"] == 300.0


def test_mask_result_rows_conservative_on_unknown_source_expression():
    # 标量子查询等无法确定来源的非数值表达式，若返回字符串则保守脱敏
    sql = (
        "SELECT region, "
        "(SELECT MAX(note) FROM orders) AS unknown_expr "
        "FROM orders"
    )
    rows = [{"region": "华东", "unknown_expr": "secret_value_123456"}]
    masked, masked_cols = mask_result_rows(
        ["region", "unknown_expr"],
        rows,
        column_sensitivity={"region": "L2"},
        sql=sql,
        dialect="mysql",
    )
    assert masked_cols == ["unknown_expr"]
    assert masked[0]["unknown_expr"] != "secret_value_123456"
    assert masked[0]["region"] == "华东"


def test_mask_result_rows_catches_sensitive_value_after_first_ten_rows():
    # 前 12 行全为普通/空值，第 13 行才出现真实手机号，必须被全量检测捕获并脱敏
    rows = [{"remark": f"normal-{i}"} for i in range(12)]
    rows.append({"remark": "13800138099"})

    masked, masked_cols = mask_result_rows(
        ["remark"],
        rows,
        column_sensitivity={"remark": "L2"},
        sql="SELECT remark FROM orders",
        dialect="sqlite",
    )
    assert masked_cols == ["remark"]
    assert masked[-1]["remark"] != "13800138099"
    assert "*" in str(masked[-1]["remark"])
