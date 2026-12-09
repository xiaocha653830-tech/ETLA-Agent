"""字段映射执行链路端到端测试：Plan.field_mappings -> Gate -> SeaTunnel HOCON。"""

import copy
import json

import pytest
from langgraph.checkpoint.memory import InMemorySaver
from pyhocon import ConfigFactory

from app.core.errors import ModelOutputInvalid
from app.registry import catalog
from app.registry.schemas import OperatorType
from app.services.config_renderer import (
    MAPPED_STREAM_NAME,
    SOURCE_STREAM_NAME,
    render_seatunnel_config,
)
from app.services.endpoint_context import EndpointContext
from app.services.gate import (
    CheckStatus,
    check_plan_config_consistency,
    check_schema_alignment,
    run_gate,
)
from app.services.llm import FakeLLMClient
from app.services.orchestrator import build_generation_graph, build_initial_state
from app.services.quality import compile_quality_config

SOURCE = EndpointContext(
    datasource_id="11111111-1111-1111-1111-111111111111",
    name="订单源库",
    type="mysql",
    config={"host": "127.0.0.1", "port": 3306, "database": "demo"},
    tables=[
        {
            "name": "orders",
            "max_level": "L3",
            "columns": [
                {"name": "order_id", "type": "BIGINT", "level": "L2"},
                {"name": "name", "type": "VARCHAR(64)", "level": "L3"},
                {"name": "order_amount", "type": "VARCHAR(32)", "level": "L2"},
                {"name": "order_date_str", "type": "VARCHAR(20)", "level": "L2"},
                {"name": "user_phone", "type": "VARCHAR(20)", "level": "L3"},
            ],
        }
    ],
)

TARGET = EndpointContext(
    datasource_id="22222222-2222-2222-2222-222222222222",
    name="数仓目标库",
    type="doris",
    config={"host": "127.0.0.1", "port": 8030, "database": "ods"},
    tables=[
        {
            "name": "ods_orders",
            "max_level": "L3",
            "columns": [
                {"name": "order_id", "type": "BIGINT", "level": "L2"},
                {"name": "customer_name", "type": "VARCHAR(64)", "level": "L3"},
                {"name": "amount", "type": "DECIMAL(10, 2)", "level": "L2"},
                {"name": "order_date", "type": "DATE", "level": "L2"},
                {"name": "user_phone", "type": "VARCHAR(20)", "level": "L3"},
            ],
        }
    ],
)


def _plan(field_mappings: list[dict], **overrides) -> dict:
    plan = {
        "name": "订单同步",
        "description": "MySQL 同步至 Doris",
        "source_datasource_id": SOURCE.datasource_id,
        "target_datasource_id": TARGET.datasource_id,
        "source_table": "orders",
        "target_table": "ods_orders",
        "steps": [
            {
                "step_id": "src",
                "operator_id": "seatunnel.source.Jdbc",
                "role": "source",
                "attributes": {
                    "url": "jdbc:mysql://127.0.0.1:3306/demo",
                    "driver": "com.mysql.cj.jdbc.Driver",
                    "query": (
                        "SELECT order_id, name, order_amount, "
                        "order_date_str, user_phone FROM orders"
                    ),
                },
            },
            {
                "step_id": "snk",
                "operator_id": "seatunnel.sink.Doris",
                "role": "sink",
                "attributes": {
                    "fenodes": "127.0.0.1:8030",
                    "database": "ods",
                    "table": "ods_orders",
                },
            },
        ],
        "field_mappings": field_mappings,
        "quality_rules": [],
    }
    plan.update(overrides)
    return plan


def _parse_hocon(config_text: str):
    return ConfigFactory.parse_string(config_text, resolve=False)


# --------------------------------------------------------------------------
# 1. 同名字段映射
# --------------------------------------------------------------------------


def test_same_name_field_mapping_renders_valid_field_mapper_hocon():
    plan = _plan(
        [
            {"source_field": "order_id", "target_field": "order_id", "transform": None},
            {"source_field": "user_phone", "target_field": "user_phone", "transform": None},
        ]
    )
    config = render_seatunnel_config(plan=plan, source=SOURCE, target=TARGET, run_id="run-1")
    parsed = _parse_hocon(config)

    assert parsed["source"]["Jdbc"]["plugin_output"] == SOURCE_STREAM_NAME
    fm = parsed["transform"]["FieldMapper"]
    assert fm["plugin_input"] == SOURCE_STREAM_NAME
    assert fm["plugin_output"] == MAPPED_STREAM_NAME
    assert dict(fm["field_mapper"]) == {
        "order_id": "order_id",
        "user_phone": "user_phone",
    }
    assert parsed["sink"]["Doris"]["plugin_input"] == MAPPED_STREAM_NAME

    report = run_gate(plan=plan, config=config, source=SOURCE, target=TARGET)
    assert report.passed is True


# --------------------------------------------------------------------------
# 2. 源字段重命名为目标字段
# --------------------------------------------------------------------------


def test_rename_field_mapping_renders_field_mapper_and_passes_gate():
    plan = _plan(
        [
            {"source_field": "order_id", "target_field": "order_id", "transform": None},
            {"source_field": "name", "target_field": "customer_name", "transform": None},
        ]
    )
    config = render_seatunnel_config(plan=plan, source=SOURCE, target=TARGET, run_id="run-2")
    parsed = _parse_hocon(config)

    fm = parsed["transform"]["FieldMapper"]
    assert dict(fm["field_mapper"]) == {
        "order_id": "order_id",
        "name": "customer_name",
    }
    assert run_gate(plan=plan, config=config, source=SOURCE, target=TARGET).passed is True


# --------------------------------------------------------------------------
# 3. 支持的字段类型转换
# --------------------------------------------------------------------------


def test_supported_transforms_render_sql_transform_hocon():
    plan = _plan(
        [
            {"source_field": "order_id", "target_field": "order_id", "transform": None},
            {"source_field": "name", "target_field": "customer_name", "transform": "trim"},
            {
                "source_field": "order_amount",
                "target_field": "amount",
                "transform": "cast_decimal(10,2)",
            },
            {
                "source_field": "order_date_str",
                "target_field": "order_date",
                "transform": "cast_date",
            },
        ]
    )
    config = render_seatunnel_config(plan=plan, source=SOURCE, target=TARGET, run_id="run-3")
    parsed = _parse_hocon(config)

    assert "FieldMapper" not in parsed["transform"]
    sql_block = parsed["transform"]["Sql"]
    assert sql_block["plugin_input"] == SOURCE_STREAM_NAME
    assert sql_block["plugin_output"] == MAPPED_STREAM_NAME
    assert sql_block["query"] == (
        "SELECT order_id, TRIM(name) AS customer_name, "
        "CAST(order_amount AS DECIMAL(10, 2)) AS amount, "
        "CAST(order_date_str AS DATE) AS order_date "
        f"FROM {SOURCE_STREAM_NAME}"
    )
    assert parsed["sink"]["Doris"]["plugin_input"] == MAPPED_STREAM_NAME

    report = run_gate(plan=plan, config=config, source=SOURCE, target=TARGET)
    assert report.passed is True


# --------------------------------------------------------------------------
# 4. 不支持的字段转换 & 注入防护
# --------------------------------------------------------------------------


@pytest.mark.parametrize(
    "bad_transform",
    [
        "mask_phone",
        "SUBSTRING(name, 1, 3); DROP TABLE orders--",
        "cast_decimal(99,2)",
    ],
)
def test_unsupported_or_unsafe_transform_is_rejected_by_renderer_and_gate(bad_transform: str):
    plan = _plan(
        [
            {"source_field": "name", "target_field": "customer_name", "transform": bad_transform},
        ]
    )
    with pytest.raises(ModelOutputInvalid, match="字段映射无法渲染"):
        render_seatunnel_config(plan=plan, source=SOURCE, target=TARGET, run_id="run-4")

    result = check_schema_alignment(plan, SOURCE, TARGET)
    assert result.status is CheckStatus.FAILED
    assert any("customer_name" in detail for detail in result.details)


# --------------------------------------------------------------------------
# 5 & 6. 源字段 / 目标字段不存在
# --------------------------------------------------------------------------


def test_missing_source_field_fails_gate_with_field_detail():
    plan = _plan([{"source_field": "nonexistent_src", "target_field": "customer_name"}])
    result = check_schema_alignment(plan, SOURCE, TARGET)
    assert result.status is CheckStatus.FAILED
    assert any("nonexistent_src" in detail for detail in result.details)


def test_missing_target_field_fails_gate_with_field_detail():
    plan = _plan([{"source_field": "name", "target_field": "nonexistent_tgt"}])
    result = check_schema_alignment(plan, SOURCE, TARGET)
    assert result.status is CheckStatus.FAILED
    assert any("nonexistent_tgt" in detail for detail in result.details)


# --------------------------------------------------------------------------
# 7. 两个源字段映射到同一个目标字段（冲突）& 重复映射
# --------------------------------------------------------------------------


def test_conflicting_target_field_is_rejected_by_renderer_and_gate():
    plan = _plan(
        [
            {"source_field": "name", "target_field": "customer_name"},
            {"source_field": "user_phone", "target_field": "customer_name"},
        ]
    )
    with pytest.raises(ModelOutputInvalid, match="写入冲突"):
        render_seatunnel_config(plan=plan, source=SOURCE, target=TARGET, run_id="run-7")

    result = check_schema_alignment(plan, SOURCE, TARGET)
    assert result.status is CheckStatus.FAILED
    assert any("customer_name" in detail and "冲突" in detail for detail in result.details)


def test_duplicate_mapping_is_rejected_by_renderer_and_gate():
    plan = _plan(
        [
            {"source_field": "order_id", "target_field": "order_id"},
            {"source_field": "order_id", "target_field": "order_id"},
        ]
    )
    with pytest.raises(ModelOutputInvalid, match="重复"):
        render_seatunnel_config(plan=plan, source=SOURCE, target=TARGET, run_id="run-dup")

    result = check_schema_alignment(plan, SOURCE, TARGET)
    assert result.status is CheckStatus.FAILED
    assert any("重复" in detail for detail in result.details)


# --------------------------------------------------------------------------
# 8. 空字段映射
# --------------------------------------------------------------------------


def test_empty_field_mappings_renders_clean_source_to_sink_hocon():
    plan = _plan([])
    config = render_seatunnel_config(plan=plan, source=SOURCE, target=TARGET, run_id="run-8")
    parsed = _parse_hocon(config)

    assert "transform" not in parsed
    assert "plugin_output" not in parsed["source"]["Jdbc"]
    assert "plugin_input" not in parsed["sink"]["Doris"]
    assert run_gate(plan=plan, config=config, source=SOURCE, target=TARGET).passed is True


# --------------------------------------------------------------------------
# 9. 多字段映射顺序稳定
# --------------------------------------------------------------------------


def test_multiple_field_mappings_preserve_deterministic_order():
    mappings = [
        {"source_field": "user_phone", "target_field": "user_phone"},
        {"source_field": "name", "target_field": "customer_name"},
        {"source_field": "order_id", "target_field": "order_id"},
    ]
    plan = _plan(mappings)
    first = render_seatunnel_config(plan=plan, source=SOURCE, target=TARGET, run_id="run-9")
    second = render_seatunnel_config(plan=plan, source=SOURCE, target=TARGET, run_id="run-9")

    assert first == second
    parsed = _parse_hocon(first)
    assert list(parsed["transform"]["FieldMapper"]["field_mapper"].items()) == [
        ("user_phone", "user_phone"),
        ("name", "customer_name"),
        ("order_id", "order_id"),
    ]


# --------------------------------------------------------------------------
# 10. 原始 Plan 不被 Renderer 修改
# --------------------------------------------------------------------------


def test_renderer_does_not_mutate_original_plan():
    plan = _plan(
        [
            {"source_field": "order_id", "target_field": "order_id"},
            {"source_field": "name", "target_field": "customer_name", "transform": "upper"},
        ]
    )
    snapshot = copy.deepcopy(plan)
    render_seatunnel_config(plan=plan, source=SOURCE, target=TARGET, run_id="run-10")
    assert plan == snapshot


# --------------------------------------------------------------------------
# 11 & 12. 现有 JDBC Source / Doris Sink 与影子表占位符不受影响
# --------------------------------------------------------------------------


def test_jdbc_source_and_doris_sink_placeholders_preserved_with_field_mappings():
    plan = _plan(
        [
            {"source_field": "order_id", "target_field": "order_id"},
            {"source_field": "name", "target_field": "customer_name"},
        ]
    )
    config = render_seatunnel_config(plan=plan, source=SOURCE, target=TARGET, run_id="run-11")
    parsed = _parse_hocon(config)

    jdbc = parsed["source"]["Jdbc"]
    assert jdbc["url"] == "${SOURCE_URL}"
    assert jdbc["user"] == "${SOURCE_USER}"
    assert jdbc["password"] == "${SOURCE_PASSWORD}"
    assert jdbc["driver"] == "com.mysql.cj.jdbc.Driver"
    assert "jdbc:mysql://127.0.0.1:3306/demo" not in config

    doris = parsed["sink"]["Doris"]
    assert doris["fenodes"] == "${TARGET_FENODES}"
    assert doris["username"] == "${TARGET_USERNAME}"
    assert doris["password"] == "${TARGET_PASSWORD}"
    assert doris["database"] == "ods"
    assert doris["table"] == "${TARGET_TABLE}"
    assert doris["sink.label-prefix"] == "etl-${RUN_LABEL}"
    assert dict(doris["doris.config"]) == {
        "format": "json",
        "read_json_by_line": "true",
    }


# --------------------------------------------------------------------------
# 附加门禁校验：类型兼容性、未知类型、必填未映射、配置一致性、质量分流协同
# --------------------------------------------------------------------------


def test_incompatible_types_without_transform_fail_gate():
    plan = _plan([{"source_field": "order_date_str", "target_field": "order_date"}])
    result = check_schema_alignment(plan, SOURCE, TARGET)
    assert result.status is CheckStatus.FAILED
    assert any("不兼容" in detail and "order_date" in detail for detail in result.details)


def test_unknown_column_type_is_not_silently_passed():
    unknown_target = EndpointContext(
        datasource_id=TARGET.datasource_id,
        name=TARGET.name,
        type=TARGET.type,
        config=TARGET.config,
        tables=[
            {
                "name": "ods_orders",
                "columns": [{"name": "customer_name", "type": "MY_CUSTOM_BLOB_V9"}],
            }
        ],
    )
    plan = _plan([{"source_field": "name", "target_field": "customer_name"}])
    result = check_schema_alignment(plan, SOURCE, unknown_target)
    assert result.status is CheckStatus.FAILED
    assert any("无法识别" in detail for detail in result.details)


def test_required_unmapped_target_column_fails_gate():
    strict_target = EndpointContext(
        datasource_id=TARGET.datasource_id,
        name=TARGET.name,
        type=TARGET.type,
        config=TARGET.config,
        tables=[
            {
                "name": "ods_orders",
                "columns": [
                    {"name": "order_id", "type": "BIGINT", "nullable": False},
                    {"name": "customer_name", "type": "VARCHAR(64)", "nullable": False},
                ],
            }
        ],
    )
    plan = _plan([{"source_field": "order_id", "target_field": "order_id"}])
    result = check_schema_alignment(plan, SOURCE, strict_target)
    assert result.status is CheckStatus.FAILED
    assert any("customer_name" in detail and "必填" in detail for detail in result.details)


def test_plan_config_consistency_catches_missing_transform_for_rename():
    plan = _plan([{"source_field": "name", "target_field": "customer_name"}])
    no_transform_config = render_seatunnel_config(
        plan=_plan([]), source=SOURCE, target=TARGET, run_id="run-mismatch"
    )
    result = check_plan_config_consistency(plan, no_transform_config)
    assert result.status is CheckStatus.FAILED
    assert any("transform" in detail for detail in result.details)


def test_quality_compiler_chains_after_field_mapping_transform():
    plan = _plan(
        [
            {"source_field": "order_id", "target_field": "order_id"},
            {"source_field": "name", "target_field": "customer_name"},
        ]
    )
    base = render_seatunnel_config(plan=plan, source=SOURCE, target=TARGET, run_id="run-q")
    runtime = base.replace('table = "${TARGET_TABLE}"', 'table = "ods_orders__shadow_v1"')
    compiled = compile_quality_config(
        runtime,
        source_table="orders",
        shadow_table="ods_orders__shadow_v1",
        rules=[
            {
                "field": "customer_name",
                "rule": "not_null",
                "params": {},
                "error_code": "CUSTOMER_NAME_NULL",
                "action": "reject",
            }
        ],
    )
    assert "FieldMapper {" in compiled
    assert 'plugin_output = "mapped_stream"' in compiled
    assert 'plugin_input = "mapped_stream"' in compiled
    assert 'plugin_output = "validated_orders"' in compiled
    assert 'plugin_input = "validated_orders"' in compiled
    assert 'table = "${table_name}"' in compiled


def test_transform_operators_registered_in_catalog():
    transforms = {op.operator_id for op in catalog.list_operators(OperatorType.TRANSFORM)}
    assert {"seatunnel.transform.FieldMapper", "seatunnel.transform.Sql"} <= transforms


def test_orchestrator_end_to_end_with_rename_and_transform():
    parse_resp = json.dumps(
        {
            "understood": (
                "将 orders 表同步到 ods_orders，"
                "并将 name 重命名为 customer_name、order_date_str 转日期"
            ),
            "source_table": "orders",
            "target_table": "ods_orders",
            "fields": ["order_id", "name", "order_date_str"],
            "filters": None,
            "schedule": None,
            "need_clarification": [],
        },
        ensure_ascii=False,
    )
    match_resp = json.dumps(
        {
            "supported": True,
            "steps": [
                {
                    "step_id": "src",
                    "operator_id": "seatunnel.source.Jdbc",
                    "role": "source",
                    "attributes": {
                        "url": "jdbc:mysql://127.0.0.1:3306/demo",
                        "driver": "com.mysql.cj.jdbc.Driver",
                        "query": "SELECT order_id, name, order_date_str FROM orders",
                    },
                },
                {
                    "step_id": "snk",
                    "operator_id": "seatunnel.sink.Doris",
                    "role": "sink",
                    "attributes": {
                        "fenodes": "127.0.0.1:8030",
                        "database": "ods",
                        "table": "ods_orders",
                    },
                },
            ],
        },
        ensure_ascii=False,
    )
    plan_resp = json.dumps(
        {
            "name": "订单字段映射同步",
            "description": "重命名 name 并转换日期",
            "source_table": "orders",
            "target_table": "ods_orders",
            "field_mappings": [
                {
                    "source_field": "order_id",
                    "target_field": "order_id",
                    "transform": None,
                    "sensitivity_level": "L2",
                },
                {
                    "source_field": "name",
                    "target_field": "customer_name",
                    "transform": None,
                    "sensitivity_level": "L3",
                },
                {
                    "source_field": "order_date_str",
                    "target_field": "order_date",
                    "transform": "cast_date",
                    "sensitivity_level": "L2",
                },
            ],
            "unmapped_source_fields": [],
            "warnings": [],
        },
        ensure_ascii=False,
    )

    graph = build_generation_graph(
        FakeLLMClient([parse_resp, match_resp, plan_resp]),
        InMemorySaver(),
    )
    state = build_initial_state(
        run_id="run-e2e",
        requirement="同步 orders 到 ods_orders，name 改名为 customer_name，order_date_str 转日期",
        source=SOURCE,
        target=TARGET,
    )
    result = graph.invoke(state, {"configurable": {"thread_id": "thread-e2e"}})

    parsed = _parse_hocon(result["config"])
    assert "Sql" in parsed["transform"]
    assert "name AS customer_name" in parsed["transform"]["Sql"]["query"]
    assert "CAST(order_date_str AS DATE) AS order_date" in parsed["transform"]["Sql"]["query"]
    assert parsed["sink"]["Doris"]["table"] == "${TARGET_TABLE}"

    gate = run_gate(
        plan=result["plan"], config=result["config"], source=SOURCE, target=TARGET
    )
    assert gate.passed is True
