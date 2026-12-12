"""ETLA P1：受控只读查询执行器、L3/L4 动态脱敏与 M11 审计账本测试。"""

import uuid

import pytest
from sqlalchemy import create_engine, select, text

from app.core.errors import PermissionDenied
from app.models.audit import AuditRecord
from app.services.analysis import execute_readonly_query
from app.services.audit import EVENT_ANALYSIS_BLOCKED, EVENT_ANALYSIS_EXECUTED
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
        # 绝不泄露原始手机号明文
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
