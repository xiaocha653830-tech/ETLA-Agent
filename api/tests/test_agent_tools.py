"""P1 Tier 1 只读工具层与受限 ReAct 探查闭环测试。"""

import json

from langgraph.checkpoint.memory import InMemorySaver
from langgraph.types import Command

from app.services.agent_tools import (
    build_discovery_registry,
    run_react_json_loop,
)
from app.services.endpoint_context import EndpointContext
from app.services.llm import FakeLLMClient, LLMToolResponse, Message, ToolCall
from app.services.orchestrator import build_generation_graph, build_initial_state


def _large_source() -> EndpointContext:
    """构造 25 张表的源库，使第 25 张表被初始 to_prompt_text(max_tables=20) 截断。"""
    tables = [
        {
            "name": f"t_{idx:02d}_dummy",
            "max_level": "L2",
            "columns": [{"name": "id", "type": "BIGINT", "level": "L2"}],
        }
        for idx in range(1, 25)
    ]
    tables.append(
        {
            "name": "t_25_settlements",
            "max_level": "L3",
            "columns": [
                {"name": "settle_id", "type": "BIGINT", "level": "L2"},
                {
                    "name": "settle_date_str",
                    "type": "VARCHAR(20)",
                    "level": "L2",
                    "sample": "2026-12-11",  # 刻意放入样本字段，验证工具绝不回传样本
                },
                {"name": "payee_phone", "type": "VARCHAR(20)", "level": "L3", "category": "手机号"},
            ],
        }
    )
    return EndpointContext(
        datasource_id="11111111-1111-1111-1111-111111111111",
        name="大库源端",
        type="mysql",
        config={"host": "127.0.0.1", "port": 3306, "database": "fin"},
        tables=tables,
    )


TARGET = EndpointContext(
    datasource_id="22222222-2222-2222-2222-222222222222",
    name="数仓目标库",
    type="doris",
    config={"host": "127.0.0.1", "port": 8030, "database": "ods"},
    tables=[
        {
            "name": "ods_settlements",
            "max_level": "L3",
            "columns": [
                {"name": "settle_id", "type": "BIGINT", "level": "L2"},
                {"name": "settle_date", "type": "DATE", "level": "L2"},
                {"name": "payee_phone", "type": "VARCHAR(20)", "level": "L3"},
            ],
        }
    ],
)


def test_discovery_tools_cover_truncated_tables_and_never_leak_samples():
    registry = build_discovery_registry(_large_source(), TARGET)

    listed = registry.invoke("list_tables", {"side": "source", "keyword": "settlement"})
    assert listed["ok"] is True
    assert listed["data"]["total_matched"] == 1
    assert listed["data"]["tables"][0]["name"] == "t_25_settlements"

    described = registry.invoke(
        "describe_table", {"side": "source", "table_name": "t_25_settlements"}
    )
    assert described["ok"] is True
    assert described["data"]["found"] is True
    raw_dump = json.dumps(described["data"], ensure_ascii=False)
    assert "2026-12-11" not in raw_dump
    assert "settle_date_str" in raw_dump


def test_type_compatibility_operator_and_dialect_tools():
    registry = build_discovery_registry(_large_source(), TARGET)

    incompatible = registry.invoke(
        "check_type_compatibility",
        {"source_type": "VARCHAR(20)", "target_type": "DATE", "transform": None},
    )
    assert incompatible["ok"] is True
    assert incompatible["data"]["compatible"] is False

    compatible = registry.invoke(
        "check_type_compatibility",
        {"source_type": "VARCHAR(20)", "target_type": "DATE", "transform": "cast_date"},
    )
    assert compatible["ok"] is True
    assert compatible["data"]["compatible"] is True

    op = registry.invoke("lookup_operator_detail", {"operator_id": "seatunnel.sink.Doris"})
    assert op["ok"] is True
    assert op["data"]["found"] is True
    assert any(attr["name"] == "database" for attr in op["data"]["attributes"])

    dialect = registry.invoke(
        "query_dialect_skill",
        {"source_engine": "mysql", "target_engine": "doris", "topic": "sink"},
    )
    assert dialect["ok"] is True
    assert dialect["data"]["count"] >= 1


def test_registry_handles_unknown_tool_and_invalid_arguments_safely():
    registry = build_discovery_registry(_large_source(), TARGET)

    unknown = registry.invoke("drop_all_tables", {})
    assert unknown["ok"] is False
    assert "未注册" in unknown["error"]

    invalid = registry.invoke("list_tables", {"side": "invalid_side"})
    assert invalid["ok"] is False
    assert "校验失败" in invalid["error"]


def test_react_loop_blocks_duplicate_calls_and_enforces_max_steps():
    registry = build_discovery_registry(_large_source(), TARGET)
    dup_call = ToolCall(
        id="c1", name="list_tables", arguments={"side": "source", "keyword": "settlement"}
    )
    llm = FakeLLMClient(
        [
            LLMToolResponse(tool_calls=(dup_call,)),
            LLMToolResponse(
                tool_calls=(
                    ToolCall(
                        id="c2",
                        name="list_tables",
                        arguments={"side": "source", "keyword": "settlement"},
                    ),
                )
            ),
            json.dumps({"understood": "已收敛", "need_clarification": []}, ensure_ascii=False),
        ]
    )

    result = run_react_json_loop(
        llm=llm,
        initial_messages=[Message(role="user", content="查结算表")],
        registry=registry,
        max_tool_calls=2,
    )

    assert result.exhausted is True
    assert result.parsed["understood"] == "已收敛"
    assert len(result.tool_trace) == 2
    assert result.tool_trace[0]["ok"] is True
    assert result.tool_trace[1]["ok"] is False
    assert "重复" in result.tool_trace[1]["summary"]


def test_orchestrator_react_discovery_resolves_truncated_table_and_survives_interrupt():
    source = _large_source()
    # 确认目标表确实被初始 Prompt 截断
    assert "t_25_settlements" not in source.to_prompt_text()

    call_list = LLMToolResponse(
        tool_calls=(
            ToolCall(
                id="call_1",
                name="list_tables",
                arguments={"side": "source", "keyword": "settlement"},
            ),
            ToolCall(
                id="call_2",
                name="describe_table",
                arguments={"side": "source", "table_name": "t_25_settlements"},
            ),
        )
    )
    parse_clarify = json.dumps(
        {
            "understood": "找到结算表 t_25_settlements，需确认目标表",
            "source_table": "t_25_settlements",
            "target_table": None,
            "fields": ["settle_id", "settle_date_str", "payee_phone"],
            "filters": None,
            "schedule": None,
            "need_clarification": [
                {"key": "target_table", "question": "写入哪张目标表？", "hint": None, "options": []}
            ],
        },
        ensure_ascii=False,
    )
    parse_done = json.dumps(
        {
            "understood": "将 t_25_settlements 同步到 ods_settlements",
            "source_table": "t_25_settlements",
            "target_table": "ods_settlements",
            "fields": ["settle_id", "settle_date_str", "payee_phone"],
            "filters": None,
            "schedule": None,
            "need_clarification": [],
        },
        ensure_ascii=False,
    )
    match_ok = json.dumps(
        {
            "supported": True,
            "steps": [
                {
                    "step_id": "src",
                    "operator_id": "seatunnel.source.Jdbc",
                    "role": "source",
                    "attributes": {
                        "url": "jdbc:mysql://127.0.0.1:3306/fin",
                        "driver": "com.mysql.cj.jdbc.Driver",
                        "query": (
                            "SELECT settle_id, settle_date_str, payee_phone "
                            "FROM t_25_settlements"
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
                        "table": "ods_settlements",
                    },
                },
            ],
        },
        ensure_ascii=False,
    )
    plan_ok = json.dumps(
        {
            "name": "结算表同步",
            "description": "将 t_25_settlements 同步至 Doris ods_settlements",
            "source_table": "t_25_settlements",
            "target_table": "ods_settlements",
            "field_mappings": [
                {
                    "source_field": "settle_id",
                    "target_field": "settle_id",
                    "transform": None,
                    "sensitivity_level": "L2",
                },
                {
                    "source_field": "settle_date_str",
                    "target_field": "settle_date",
                    "transform": "cast_date",
                    "sensitivity_level": "L2",
                },
                {
                    "source_field": "payee_phone",
                    "target_field": "payee_phone",
                    "transform": None,
                    "sensitivity_level": "L3",
                },
            ],
            "unmapped_source_fields": [],
            "warnings": [],
        },
        ensure_ascii=False,
    )

    llm = FakeLLMClient([call_list, parse_clarify, parse_done, match_ok, plan_ok])
    graph = build_generation_graph(llm, InMemorySaver())
    config = {"configurable": {"thread_id": "thread-react-large-db"}}

    first = graph.invoke(
        build_initial_state(
            run_id="run-react-1",
            requirement="把结算表同步到数仓",
            source=source,
            target=TARGET,
        ),
        config,
    )
    assert first.get("__interrupt__")
    assert len(first["tool_trace"]) == 2
    assert [t["tool"] for t in first["tool_trace"]] == ["list_tables", "describe_table"]

    resumed = graph.invoke(
        Command(resume={"answers": {"target_table": "ods_settlements"}}),
        config,
    )
    assert resumed["gate_report"]["passed"] is True
    assert resumed["plan"]["source_table"] == "t_25_settlements"
    assert len(resumed["tool_trace"]) == 2
