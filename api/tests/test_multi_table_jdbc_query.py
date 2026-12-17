"""方案 B：受控多表 JDBC query 的 SQLGlot AST 虚拟 Schema 校验与子查询全表对账测试。"""

from __future__ import annotations

import uuid

from sqlalchemy import create_engine, text
from sqlalchemy.pool import StaticPool

from app.api.routes import analysis as analysis_route
from app.models.approval import Preparation, PreparationStatus, RiskLevel
from app.models.datasource import MetadataProfile
from app.models.etla_task import EtlaTask, EtlaTaskMode, EtlaTaskStatus
from app.models.execution import ExecutionRun, ExecutionRunStatus
from app.models.version import PipelineVersion, VersionStatus
from app.services.config_renderer import render_seatunnel_config
from app.services.endpoint_context import EndpointContext
from app.services.etla_orchestrator import _run_full_table_reconciliation
from app.services.gate import run_gate
from app.services.query_schema import extract_jdbc_query_schema


def _source_ctx() -> EndpointContext:
    return EndpointContext(
        datasource_id="src-pg",
        name="etla_demo_dw",
        type="postgresql",
        config={"host": "127.0.0.1", "port": 5432, "database": "etla_demo_dw"},
        tables=[
            {
                "name": "fact_sales",
                "columns": [
                    {"name": "order_id", "type": "INTEGER", "level": "L1"},
                    {"name": "product_id", "type": "INTEGER", "level": "L1"},
                    {"name": "region_id", "type": "INTEGER", "level": "L1"},
                    {"name": "quantity", "type": "INTEGER", "level": "L2"},
                    {"name": "order_date", "type": "DATE", "level": "L1"},
                ],
            },
            {
                "name": "dim_product",
                "columns": [
                    {"name": "product_id", "type": "INTEGER", "level": "L1"},
                    {"name": "product_name", "type": "VARCHAR(128)", "level": "L2"},
                ],
            },
            {
                "name": "dim_region",
                "columns": [
                    {"name": "region_id", "type": "INTEGER", "level": "L1"},
                    {"name": "city", "type": "VARCHAR(64)", "level": "L1"},
                    {"name": "province", "type": "VARCHAR(64)", "level": "L1"},
                ],
            },
        ],
    )


def _target_ctx() -> EndpointContext:
    return EndpointContext(
        datasource_id="tgt-doris",
        name="etl_agent_target",
        type="doris",
        config={"host": "127.0.0.1", "port": 8050, "database": "etl_agent_target"},
        tables=[
            {
                "name": "top3_products_shanghai",
                "columns": [
                    {
                        "name": "product_name",
                        "type": "VARCHAR(128)",
                        "nullable": False,
                        "level": "L2",
                    },
                    {
                        "name": "total_quantity",
                        "type": "BIGINT",
                        "nullable": True,
                        "level": "L2",
                    },
                ],
            }
        ],
    )


_SHANGHAI_TOP3_SQL = (
    "SELECT dp.product_name, SUM(fs.quantity) AS total_quantity "
    "FROM fact_sales AS fs "
    "JOIN dim_product AS dp ON fs.product_id = dp.product_id "
    "JOIN dim_region AS dr ON fs.region_id = dr.region_id "
    "WHERE dr.city = '上海市' "
    "GROUP BY dp.product_name "
    "ORDER BY total_quantity DESC LIMIT 3"
)


def test_extract_jdbc_query_schema_multi_table_join_and_aggregate():
    res = extract_jdbc_query_schema(_SHANGHAI_TOP3_SQL, _source_ctx())
    assert res.errors == []
    assert res.is_multi_table_or_aggregate is True
    assert set(res.referenced_tables) == {"fact_sales", "dim_product", "dim_region"}
    assert set(res.columns.keys()) == {"product_name", "total_quantity"}
    assert res.columns["product_name"]["type"] == "VARCHAR(128)"
    assert res.columns["product_name"]["level"] == "L2"
    assert res.columns["total_quantity"]["type"] == "BIGINT"
    assert res.columns["total_quantity"]["level"] == "L2"


def test_extract_jdbc_query_schema_rejects_nonexistent_table_column_and_dml():
    bad_tbl = extract_jdbc_query_schema("SELECT a.id FROM fake_table a", _source_ctx())
    assert bad_tbl.errors

    bad_col = extract_jdbc_query_schema(
        "SELECT dp.ghost_col FROM fact_sales fs "
        "JOIN dim_product dp ON fs.product_id = dp.product_id",
        _source_ctx(),
    )
    assert any("ghost_col" in e for e in bad_col.errors)

    bad_dml = extract_jdbc_query_schema("DELETE FROM fact_sales", _source_ctx())
    assert bad_dml.errors


def test_extract_jdbc_query_schema_rejects_multi_table_star_and_unaliased_agg():
    star_res = extract_jdbc_query_schema(
        "SELECT * FROM fact_sales fs JOIN dim_product dp ON fs.product_id = dp.product_id",
        _source_ctx(),
    )
    assert any("SELECT *" in e for e in star_res.errors)

    no_alias = extract_jdbc_query_schema(
        "SELECT dp.product_name, SUM(fs.quantity) "
        "FROM fact_sales fs JOIN dim_product dp ON fs.product_id = dp.product_id "
        "GROUP BY dp.product_name",
        _source_ctx(),
    )
    assert any("别名" in e for e in no_alias.errors)


def test_gate_passes_multi_table_join_plan_against_real_target_table():
    plan = {
        "name": "shanghai_top3_products",
        "description": "多表聚合迁移至 Doris",
        "source_datasource_id": "src-pg",
        "target_datasource_id": "tgt-doris",
        "source_table": "fact_sales",
        "target_table": "top3_products_shanghai",
        "steps": [
            {
                "step_id": "src",
                "operator_id": "seatunnel.source.Jdbc",
                "role": "source",
                "attributes": {
                    "url": "jdbc:postgresql://127.0.0.1:5432/etla_demo_dw",
                    "driver": "org.postgresql.Driver",
                    "query": _SHANGHAI_TOP3_SQL,
                },
            },
            {
                "step_id": "sink",
                "operator_id": "seatunnel.sink.Doris",
                "role": "sink",
                "attributes": {
                    "fenodes": "etl-doris-fe:8030",
                    "database": "etl_agent_target",
                    "table": "top3_products_shanghai",
                },
            },
        ],
        "field_mappings": [
            {"source_field": "product_name", "target_field": "product_name", "transform": None},
            {
                "source_field": "total_quantity",
                "target_field": "total_quantity",
                "transform": "cast_bigint",
            },
        ],
        "quality_rules": [],
    }
    config = render_seatunnel_config(
        plan=plan, source=_source_ctx(), target=_target_ctx(), run_id="run-multi-test"
    )
    report = run_gate(
        plan=plan, config=config, source=_source_ctx(), target=_target_ctx(), strict=True
    )
    assert report.passed is True, report.to_dict()


def test_gate_rejects_multi_table_join_with_hallucinated_source_column():
    plan = {
        "name": "bad_join_plan",
        "description": "包含不存在源列的多表查询",
        "source_datasource_id": "src-pg",
        "target_datasource_id": "tgt-doris",
        "source_table": "fact_sales",
        "target_table": "top3_products_shanghai",
        "steps": [
            {
                "step_id": "src",
                "operator_id": "seatunnel.source.Jdbc",
                "role": "source",
                "attributes": {
                    "url": "jdbc:postgresql://127.0.0.1:5432/etla_demo_dw",
                    "driver": "org.postgresql.Driver",
                    "query": (
                        "SELECT dp.not_exist_name AS product_name, "
                        "SUM(fs.quantity) AS total_quantity "
                        "FROM fact_sales fs JOIN dim_product dp ON fs.product_id = dp.product_id "
                        "GROUP BY dp.not_exist_name"
                    ),
                },
            },
            {
                "step_id": "sink",
                "operator_id": "seatunnel.sink.Doris",
                "role": "sink",
                "attributes": {
                    "fenodes": "etl-doris-fe:8030",
                    "database": "etl_agent_target",
                    "table": "top3_products_shanghai",
                },
            },
        ],
        "field_mappings": [
            {"source_field": "product_name", "target_field": "product_name", "transform": None},
            {"source_field": "total_quantity", "target_field": "total_quantity", "transform": None},
        ],
        "quality_rules": [],
    }
    config = render_seatunnel_config(
        plan=plan, source=_source_ctx(), target=_target_ctx(), run_id="run-multi-test"
    )
    report = run_gate(
        plan=plan, config=config, source=_source_ctx(), target=_target_ctx(), strict=True
    )
    assert report.passed is False
    schema_check = next(c for c in report.checks if c.name == "Schema 对齐")
    assert any("not_exist_name" in d for d in schema_check.details)


def test_hybrid_reconciliation_supports_multi_table_source_subquery(
    client, session_factory, auth_headers, monkeypatch
):
    """验证 Hybrid 全表聚合对账对多表 JOIN 源查询自动采用只读子查询并准确核对 COUNT/NULL/SUM。"""
    headers = auth_headers("multi-rec@example.com")
    project = client.post("/api/v1/projects", json={"name": "多表对账项目"}, headers=headers).json()
    pid = project["id"]

    src_ds = client.post(
        "/api/v1/datasources",
        json={
            "project_id": pid,
            "name": "PG数仓",
            "type": "postgresql",
            "config": {"host": "127.0.0.1", "port": 5432, "database": "etla_demo_dw"},
            "credential": {"username": "pg_w", "password": "w"},
            "readonly_credential": {"username": "pg_ro", "password": "ro"},
        },
        headers=headers,
    ).json()
    tgt_ds = client.post(
        "/api/v1/datasources",
        json={
            "project_id": pid,
            "name": "Doris目标",
            "type": "doris",
            "config": {"host": "127.0.0.1", "port": 8050, "database": "etl_agent_target"},
            "credential": {"username": "root", "password": "w"},
            "readonly_credential": {"username": "etla_ro", "password": "ro"},
        },
        headers=headers,
    ).json()

    src_engine = create_engine(
        "sqlite+pysqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    tgt_engine = create_engine(
        "sqlite+pysqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    with src_engine.begin() as conn:
        conn.execute(text("CREATE TABLE dim_product (product_id INT, product_name TEXT)"))
        conn.execute(text("CREATE TABLE dim_region (region_id INT, city TEXT, province TEXT)"))
        conn.execute(
            text(
                "CREATE TABLE fact_sales "
                "(order_id INT, product_id INT, region_id INT, quantity INT)"
            )
        )
        conn.execute(
            text(
                "INSERT INTO dim_product VALUES "
                "(1, 'AirPods Pro 3'), (2, 'iPhone 17 Pro'), (3, 'MacBook Pro 14')"
            )
        )
        conn.execute(text("INSERT INTO dim_region VALUES (1, '上海市', '上海市')"))
        conn.execute(
            text(
                "INSERT INTO fact_sales VALUES (101, 1, 1, 4), (102, 2, 1, 3), (103, 3, 1, 1)"
            )
        )
    with tgt_engine.begin() as conn:
        conn.execute(
            text("CREATE TABLE top3_products_shanghai (product_name TEXT, total_quantity INT)")
        )
        conn.execute(
            text(
                "INSERT INTO top3_products_shanghai VALUES "
                "('AirPods Pro 3', 4), ('iPhone 17 Pro', 3), ('MacBook Pro 14', 1)"
            )
        )

    class _NoClose:
        def __init__(self, eng):
            self._eng = eng

        def __getattr__(self, item):
            return getattr(self._eng, item)

        def dispose(self):
            pass

    monkeypatch.setattr(
        analysis_route,
        "open_readonly_engine",
        lambda ds: _NoClose(src_engine if str(ds.id) == src_ds["id"] else tgt_engine),
    )

    with session_factory() as db:
        from datetime import UTC, datetime, timedelta

        from sqlalchemy import select

        from app.models.identity import User

        user = db.scalar(select(User).limit(1))
        assert user is not None

        db.add_all(
            [
                MetadataProfile(
                    datasource_id=uuid.UUID(src_ds["id"]),
                    schema_json={"tables": _source_ctx().tables},
                    sensitivity_tags={},
                    max_level="L2",
                    tables_scanned=3,
                ),
                MetadataProfile(
                    datasource_id=uuid.UUID(tgt_ds["id"]),
                    schema_json={"tables": _target_ctx().tables},
                    sensitivity_tags={},
                    max_level="L2",
                    tables_scanned=1,
                ),
            ]
        )
        plan = {
            "name": "shanghai_top3_products",
            "source_table": "fact_sales",
            "target_table": "top3_products_shanghai",
            "steps": [
                {
                    "step_id": "src",
                    "operator_id": "seatunnel.source.Jdbc",
                    "role": "source",
                    "attributes": {"query": _SHANGHAI_TOP3_SQL},
                }
            ],
            "field_mappings": [
                {"source_field": "product_name", "target_field": "product_name"},
                {"source_field": "total_quantity", "target_field": "total_quantity"},
            ],
        }
        ver = PipelineVersion(
            project_id=uuid.UUID(pid),
            version_no=1,
            created_by=user.id,
            status=VersionStatus.FROZEN,
            sha256="a" * 64,
            etl_plan=plan,
            config="",
            quality_rules=[],
        )
        db.add(ver)
        db.flush()
        prep = Preparation(
            project_id=uuid.UUID(pid),
            version_id=ver.id,
            created_by=user.id,
            status=PreparationStatus.COMMITTED,
            risk_level=RiskLevel.P3,
            fingerprint="a" * 64,
            impact_scope={},
            data_grading={},
            budget={},
            rollback_plan={},
            risk_reasons=[],
            expires_at=datetime.now(UTC) + timedelta(hours=1),
        )
        db.add(prep)
        db.flush()
        exec_run = ExecutionRun(
            project_id=uuid.UUID(pid),
            version_id=ver.id,
            preparation_id=prep.id,
            created_by=user.id,
            status=ExecutionRunStatus.SUCCEEDED,
            environment="dev",
            artifact="a" * 64,
        )
        db.add(exec_run)
        db.flush()
        task = EtlaTask(
            project_id=uuid.UUID(pid),
            created_by=user.id,
            requested_mode=EtlaTaskMode.HYBRID,
            resolved_intent="hybrid",
            intent_reason="test",
            status=EtlaTaskStatus.EXECUTING_MIGRATION,
            user_prompt="test",
            source_datasource_id=uuid.UUID(src_ds["id"]),
            target_datasource_id=uuid.UUID(tgt_ds["id"]),
            execution_run_id=exec_run.id,
            step_log=[],
        )
        db.add(task)
        db.commit()

        report = _run_full_table_reconciliation(
            db, task=task, exec_run=exec_run, actor="system:test"
        )
        assert report["consistent"] is True
        assert report["count"]["source"] == 3
        assert report["count"]["target"] == 3
        qty_sum = next(s for s in report["sums"] if s["source_field"] == "total_quantity")
        assert qty_sum["status"] == "compared"
        assert qty_sum["source_sum"] == 8.0
        assert qty_sum["target_sum"] == 8.0
        assert qty_sum["matched"] is True

    src_engine.dispose()
    tgt_engine.dispose()
