"""P0 方案自检与反思修复闭环测试（Reflection + Replanning）。

全部使用 ``FakeLLMClient`` + ``InMemorySaver``，离线确定性运行。
"""

import json

import pytest
from langgraph.checkpoint.memory import InMemorySaver

from app.core.errors import ModelOutputInvalid
from app.services.endpoint_context import EndpointContext
from app.services.llm import FakeLLMClient
from app.services.orchestrator import (
    MAX_REPAIR_ATTEMPTS,
    build_generation_graph,
    build_initial_state,
)
from app.services.prompts import build_parse_messages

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
                {"name": "order_id", "type": "BIGINT", "level": "L2", "category": "业务数据"},
                {"name": "order_date_str", "type": "VARCHAR(20)", "level": "L2"},
                {"name": "user_phone", "type": "VARCHAR(20)", "level": "L3", "category": "手机号"},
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
                {"name": "order_date", "type": "DATE", "level": "L2"},
                {"name": "user_phone", "type": "VARCHAR(20)", "level": "L3"},
            ],
        }
    ],
)

PARSE_OK = json.dumps(
    {
        "understood": "把 orders 表同步到 Doris ods_orders",
        "source_table": "orders",
        "target_table": "ods_orders",
        "fields": ["order_id", "order_date_str", "user_phone"],
        "filters": None,
        "schedule": None,
        "need_clarification": [],
    },
    ensure_ascii=False,
)

MATCH_OK = json.dumps(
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
                    "query": "SELECT order_id, order_date_str, user_phone FROM orders",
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

MATCH_WITH_DEPRECATED_ATTR = json.dumps(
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
                    "query": "SELECT order_id, order_date_str, user_phone FROM orders",
                },
            },
            {
                "step_id": "snk",
                "operator_id": "seatunnel.sink.Doris",
                "role": "sink",
                "attributes": {
                    "fenodes": "127.0.0.1:8030",
                    "table.identifier": "ods.ods_orders",
                },
            },
        ],
    },
    ensure_ascii=False,
)

PLAN_OK = json.dumps(
    {
        "name": "订单同步",
        "description": "将 orders 同步到 ods_orders",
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
                "source_field": "order_date_str",
                "target_field": "order_date",
                "transform": "cast_date",
                "sensitivity_level": "L2",
            },
            {
                "source_field": "user_phone",
                "target_field": "user_phone",
                "transform": None,
                "sensitivity_level": "L3",
            },
        ],
        "unmapped_source_fields": [],
        "warnings": [],
    },
    ensure_ascii=False,
)

PLAN_WITH_INVALID_TRANSFORM = json.dumps(
    {
        "name": "订单同步",
        "description": "将 orders 同步到 ods_orders",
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
                "source_field": "order_date_str",
                "target_field": "order_date",
                "transform": "TO_DATE(order_date_str)",
                "sensitivity_level": "L2",
            },
        ],
        "unmapped_source_fields": [],
        "warnings": [],
    },
    ensure_ascii=False,
)

REPAIR_FIX_DEPRECATED_ATTR = json.dumps(
    {
        "repair_summary": (
            "移除已废弃的 table.identifier，补齐 Doris Sink 的 database 与 table 属性"
        ),
        "source_table": "orders",
        "target_table": "ods_orders",
        "steps": json.loads(MATCH_OK)["steps"],
        "field_mappings": json.loads(PLAN_OK)["field_mappings"],
    },
    ensure_ascii=False,
)

REPAIR_FIX_TRANSFORM = json.dumps(
    {
        "repair_summary": "将不受支持的自由 SQL 表达式替换为白名单转换 cast_date",
        "source_table": "orders",
        "target_table": "ods_orders",
        "steps": json.loads(MATCH_OK)["steps"],
        "field_mappings": json.loads(PLAN_OK)["field_mappings"],
    },
    ensure_ascii=False,
)


def _initial(run_id: str = "run-reflect"):
    return build_initial_state(
        run_id=run_id,
        requirement="把 orders 表同步到 Doris ods_orders",
        source=SOURCE,
        target=TARGET,
    )


def _config(thread: str):
    return {"configurable": {"thread_id": thread}}


def test_valid_plan_passes_gate_without_repair():
    llm = FakeLLMClient([PARSE_OK, MATCH_OK, PLAN_OK])
    graph = build_generation_graph(llm, InMemorySaver())

    result = graph.invoke(_initial("run-clean"), _config("thread-clean"))

    assert result["gate_report"]["passed"] is True
    assert result["repair_attempts"] == 0
    assert result["repair_history"] == []
    assert len(llm.calls) == 3


def test_deprecated_attribute_triggers_reflection_and_self_repairs():
    llm = FakeLLMClient(
        [PARSE_OK, MATCH_WITH_DEPRECATED_ATTR, PLAN_OK, REPAIR_FIX_DEPRECATED_ATTR]
    )
    graph = build_generation_graph(llm, InMemorySaver())

    result = graph.invoke(_initial("run-attr"), _config("thread-attr"))

    assert result["gate_report"]["passed"] is True
    assert result["repair_attempts"] == 1
    assert len(result["repair_history"]) == 1
    assert "table.identifier" in json.dumps(
        result["repair_history"][0]["failed_checks"], ensure_ascii=False
    )
    assert "database" in result["repair_history"][0]["repair_summary"]
    assert len(llm.calls) == 4
    # 验证第 4 次调用确实把门禁报错传给了模型
    repair_prompt = llm.calls[3][1].content
    assert "table.identifier" in repair_prompt


def test_render_error_from_invalid_transform_self_repairs():
    llm = FakeLLMClient(
        [PARSE_OK, MATCH_OK, PLAN_WITH_INVALID_TRANSFORM, REPAIR_FIX_TRANSFORM]
    )
    graph = build_generation_graph(llm, InMemorySaver())

    result = graph.invoke(_initial("run-render-fix"), _config("thread-render-fix"))

    assert result["gate_report"]["passed"] is True
    assert result["repair_attempts"] == 1
    assert result["render_error"] == ""
    assert "CAST(order_date_str AS DATE) AS order_date" in result["config"]


def test_repair_stops_at_max_attempts_and_adds_warning():
    bad_repair = json.dumps(
        {
            "repair_summary": "未真正移除废弃属性",
            "source_table": "orders",
            "target_table": "ods_orders",
            "steps": json.loads(MATCH_WITH_DEPRECATED_ATTR)["steps"],
            "field_mappings": json.loads(PLAN_OK)["field_mappings"],
        },
        ensure_ascii=False,
    )
    llm = FakeLLMClient(
        [PARSE_OK, MATCH_WITH_DEPRECATED_ATTR, PLAN_OK, bad_repair, bad_repair]
    )
    graph = build_generation_graph(llm, InMemorySaver())

    result = graph.invoke(_initial("run-cap"), _config("thread-cap"))

    assert result["gate_report"]["passed"] is False
    assert result["repair_attempts"] == MAX_REPAIR_ATTEMPTS
    assert len(result["repair_history"]) == MAX_REPAIR_ATTEMPTS
    assert any("自动门禁自检修复已达上限" in w for w in result["warnings"])
    assert len(llm.calls) == 3 + MAX_REPAIR_ATTEMPTS


def test_persistent_render_error_after_max_attempts_raises():
    still_invalid = json.dumps(
        {
            "repair_summary": "仍然给了非法表达式",
            "source_table": "orders",
            "target_table": "ods_orders",
            "steps": json.loads(MATCH_OK)["steps"],
            "field_mappings": json.loads(PLAN_WITH_INVALID_TRANSFORM)["field_mappings"],
        },
        ensure_ascii=False,
    )
    llm = FakeLLMClient(
        [PARSE_OK, MATCH_OK, PLAN_WITH_INVALID_TRANSFORM, still_invalid, still_invalid]
    )
    graph = build_generation_graph(llm, InMemorySaver())

    with pytest.raises(ModelOutputInvalid):
        graph.invoke(_initial("run-render-fail"), _config("thread-render-fail"))


def test_repair_loop_blocks_hallucinated_operator_and_preserves_invariants():
    hallucinated_repair = json.dumps(
        {
            "repair_summary": "企图偷换为未注册的 Kafka 算子",
            "source_table": "orders",
            "target_table": "ods_orders",
            "source_datasource_id": "99999999-9999-9999-9999-999999999999",
            "quality_rules": [
                {"field": "order_id", "rule": "not_null", "error_code": "E1", "action": "reject"}
            ],
            "steps": [
                {
                    "step_id": "src",
                    "operator_id": "seatunnel.source.Kafka",
                    "role": "source",
                    "attributes": {},
                }
            ],
            "field_mappings": json.loads(PLAN_OK)["field_mappings"],
        },
        ensure_ascii=False,
    )
    llm = FakeLLMClient(
        [PARSE_OK, MATCH_WITH_DEPRECATED_ATTR, PLAN_OK, hallucinated_repair]
    )
    graph = build_generation_graph(llm, InMemorySaver(), max_repair_attempts=1)

    result = graph.invoke(_initial("run-hallucination"), _config("thread-hallucination"))

    assert result["repair_attempts"] == 1
    assert any("未注册算子" in w for w in result["warnings"])
    # 原算子链、数据源绑定与 quality_rules=[] 均未被破坏
    assert all(
        step["operator_id"] != "seatunnel.source.Kafka" for step in result["plan"]["steps"]
    )
    assert result["plan"]["source_datasource_id"] == SOURCE.datasource_id
    assert result["plan"]["quality_rules"] == []


def test_parse_prompt_includes_unsupported_engine_guard():
    messages = build_parse_messages(
        requirement="从 Kafka topic 实时读取订单写入 Doris",
        source_context=SOURCE.to_prompt_text(),
        target_context=TARGET.to_prompt_text(),
    )
    assert "Kafka" in messages[0].content
    assert "算子选择器" in messages[0].content


def test_missing_target_table_skips_reflection_and_warns_user():
    """目标表在目标库探查结果中不存在时，跳过无效反思修复并给出清晰用户提示。"""
    plan_missing_target = json.dumps(
        {
            "name": "同步到不存在的新表",
            "description": "测试目标表缺失直接提示",
            "source_table": "orders",
            "target_table": "huadong_product",
            "field_mappings": [
                {"source_field": "id", "target_field": "id", "transform": None}
            ],
            "unmapped_source_fields": [],
            "warnings": [],
        },
        ensure_ascii=False,
    )
    # 仅准备 3 次响应（parse / match / plan），绝不进入第 4 次 repair 调用
    llm = FakeLLMClient([PARSE_OK, MATCH_OK, plan_missing_target])
    graph = build_generation_graph(llm, InMemorySaver(), max_repair_attempts=2)

    result = graph.invoke(_initial("run-missing-tgt"), _config("thread-missing-tgt"))

    assert len(llm.calls) == 3
    assert result["gate_report"]["passed"] is False
    assert any(
        "huadong_product" in w and "尚未真实存在" in w and "元数据探查" in w
        for w in result["warnings"]
    )


def test_reflection_timeout_preserves_generated_plan_with_warning():
    """反思修复阶段发生模型超时时，降级保留上游已生成方案与门禁报告，不丢弃整条任务。"""
    from app.core.errors import ModelTimeout

    class _TimeoutOnRepairLLM(FakeLLMClient):
        def complete_json(self, messages, *, temperature=0.0):
            if len(self.calls) >= 3:
                raise ModelTimeout("模型调用超时（APITimeoutError）")
            return super().complete_json(messages, temperature=temperature)

    llm = _TimeoutOnRepairLLM([PARSE_OK, MATCH_WITH_DEPRECATED_ATTR, PLAN_OK])
    graph = build_generation_graph(llm, InMemorySaver(), max_repair_attempts=2)

    result = graph.invoke(_initial("run-repair-timeout"), _config("thread-repair-timeout"))

    assert result["plan"]["target_table"] == "ods_orders"
    assert result["gate_report"]["passed"] is False
    assert any("自动反思修复未完成" in w and "超时" in w for w in result["warnings"])
