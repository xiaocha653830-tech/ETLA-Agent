"""ETLA P3：Qdrant/ES 四维隔离增量适配器、generate_plan 候选注入与审批反馈飞轮测试。"""

import json

from langgraph.checkpoint.memory import InMemorySaver

from app.services.endpoint_context import EndpointContext
from app.services.llm import FakeLLMClient
from app.services.orchestrator import build_generation_graph, build_initial_state
from app.services.semantic import (
    FakeEmbeddingClient,
    InMemoryColumnSemanticStore,
    InMemoryValueCatalogStore,
    MappingCandidateRetriever,
    MetadataScope,
    UnifiedColumnDoc,
    deterministic_point_id,
    parse_yaml_overlay,
)
from app.services.semantic.feedback import extract_approved_aliases
from app.services.semantic.http_stores import ESValueStore, QdrantColumnStore


def test_qdrant_and_es_http_stores_enforce_four_dim_filters_and_never_delete_index():
    qdrant_calls: list[tuple[str, str, object]] = []

    def fake_qdrant(method, url, body, timeout):
        qdrant_calls.append((method, url, body))
        if method == "GET" and url.endswith("/collections/etl_col_v1_doris"):
            return 200, {"status": "ok"}
        if method == "POST" and url.endswith("/points/search"):
            return 200, {"result": []}
        return 200, {"status": "ok"}

    scope = MetadataScope(
        tenant_id="t1",
        project_id="p1",
        datasource_id="ds1",
        datasource_name="Doris目标库",
        profile_id="prof1",
        engine="doris",
    )
    doc_l2 = UnifiedColumnDoc(
        scope=scope,
        table_name="ods_orders",
        column_name="region_name",
        physical_type="VARCHAR(32)",
        sensitivity_level="L2",
        aliases=["大区"],
        safe_enum_values=["华东", "华南"],
    )
    doc_l3 = UnifiedColumnDoc(
        scope=scope,
        table_name="ods_orders",
        column_name="user_phone",
        physical_type="VARCHAR(20)",
        sensitivity_level="L3",
        safe_enum_values=["13800138000"],  # 仓储层二次拦截，绝不入 ES
    )

    q_store = QdrantColumnStore(
        base_url="http://qdrant.local:6333",
        collection_name="etl_col_v1",
        vector_size=4,
        transport=fake_qdrant,
    )
    pid = deterministic_point_id(scope, "ods_orders", "region_name", "name")
    assert q_store.upsert_columns([doc_l2], {pid: [0.1, 0.2, 0.3, 0.4]}) == 1
    q_store.search_columns(scope=scope, query_vector=[0.1, 0.2, 0.3, 0.4], table_name="ods_orders")
    q_store.delete_by_profile(
        tenant_id="t1", project_id="p1", datasource_id="ds1", profile_id="prof1", engine="doris"
    )

    # 验证按引擎分集合（etl_col_v1_doris）且写入 datasource_name，绝不发起 DELETE collection
    assert not any(m == "DELETE" for m, _, _ in qdrant_calls)
    upsert_urls = [u for m, u, _ in qdrant_calls if "/points?wait=true" in u]
    assert upsert_urls and upsert_urls[0].endswith("/collections/etl_col_v1_doris/points?wait=true")
    upsert_body = [b for m, u, b in qdrant_calls if "/points?wait=true" in u][0]
    assert upsert_body["points"][0]["payload"]["datasource_name"] == "Doris目标库"
    search_url, search_body = [(u, b) for m, u, b in qdrant_calls if u.endswith("/points/search")][
        0
    ]
    assert search_url.endswith("/collections/etl_col_v1_doris/points/search")
    must_keys = {item["key"] for item in search_body["filter"]["must"]}
    assert {"tenant_id", "project_id", "datasource_id", "profile_id", "table_name"} == must_keys

    # ES 验证：绝不 DELETE index，L3 绝不写入，查询带四维 bool.filter
    es_calls: list[tuple[str, str, object]] = []

    def fake_es(method, url, body, timeout):
        es_calls.append((method, url, body))
        if method == "HEAD":
            return 200, {}
        if url.endswith("/_search"):
            return 200, {"hits": {"hits": []}}
        return 200, {"deleted": 2}

    es_store = ESValueStore(base_url="http://es.local:9200", transport=fake_es)
    written = es_store.upsert_values([doc_l2, doc_l3])
    assert written == 2  # 只写了 doc_l2 的 2 个枚举值，doc_l3 被硬拦截
    bulk_body = [b for m, u, b in es_calls if "_bulk" in u][0]
    assert "13800138000" not in str(bulk_body)
    assert "etl_value_catalog_v1_doris" in str(bulk_body)
    assert "Doris目标库" in str(bulk_body)
    assert not any(m == "DELETE" for m, _, _ in es_calls)

    es_store.search_by_values(scope=scope, values=["华东"], table_name="ods_orders")
    es_search_url, es_search = [(u, b) for m, u, b in es_calls if u.endswith("/_search")][0]
    assert es_search_url.endswith("/etl_value_catalog_v1_doris/_search")
    filter_fields = {
        next(iter(f.get("term", f.get("terms", {})).keys()))
        for f in es_search["query"]["bool"]["filter"]
    }
    assert {"tenant_id", "project_id", "datasource_id", "profile_id"} <= filter_fields


def test_orchestrator_injects_semantic_candidates_into_generate_plan_prompt():
    source = EndpointContext(
        datasource_id="11111111-1111-1111-1111-111111111111",
        profile_id="sp1",
        name="源库",
        type="mysql",
        config={"host": "127.0.0.1", "port": 3306, "database": "demo"},
        tables=[
            {
                "name": "src_orders",
                "max_level": "L3",
                "columns": [
                    {"name": "order_id", "type": "BIGINT", "level": "L2"},
                    {"name": "cust_tel_no", "type": "VARCHAR(20)", "level": "L3"},
                ],
            }
        ],
    )
    target = EndpointContext(
        datasource_id="22222222-2222-2222-2222-222222222222",
        profile_id="tp1",
        name="目标库",
        type="doris",
        config={"host": "127.0.0.1", "port": 8030, "database": "ods"},
        tables=[
            {
                "name": "ods_orders",
                "max_level": "L3",
                "columns": [
                    {"name": "order_id", "type": "BIGINT", "level": "L2"},
                    {"name": "user_phone", "type": "VARCHAR(20)", "level": "L3"},
                ],
            }
        ],
    )
    src_overlay = parse_yaml_overlay(
        "tables:\n  - name: src_orders\n    columns:\n"
        "      - name: cust_tel_no\n        description: 客户手机号\n        alias: [手机号]\n"
    )
    tgt_overlay = parse_yaml_overlay(
        "tables:\n  - name: ods_orders\n    columns:\n"
        "      - name: user_phone\n        description: 用户手机号\n        alias: [手机号]\n"
    )

    emb = FakeEmbeddingClient(dimension=64)
    col_store = InMemoryColumnSemanticStore()
    tgt_scope = MetadataScope(
        tenant_id="t1",
        project_id="p1",
        datasource_id=target.datasource_id,
        profile_id="tp1",
        engine="doris",
    )
    tgt_doc = UnifiedColumnDoc(
        scope=tgt_scope,
        table_name="ods_orders",
        column_name="user_phone",
        physical_type="VARCHAR(20)",
        sensitivity_level="L3",
        description="用户手机号",
        aliases=["手机号"],
    )
    vec_map = {
        deterministic_point_id(tgt_scope, "ods_orders", "user_phone", f): v
        for (f, _), v in zip(
            tgt_doc.facets(), emb.embed_texts([txt for _, txt in tgt_doc.facets()]), strict=True
        )
    }
    col_store.upsert_columns([tgt_doc], vec_map)

    retriever = MappingCandidateRetriever(
        embedding=emb, column_store=col_store, value_store=InMemoryValueCatalogStore()
    )

    llm = FakeLLMClient(
        [
            json.dumps(
                {
                    "understood": "同步 src_orders 到 ods_orders",
                    "source_table": "src_orders",
                    "target_table": "ods_orders",
                    "fields": ["order_id", "cust_tel_no"],
                    "need_clarification": [],
                },
                ensure_ascii=False,
            ),
            json.dumps(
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
                                "query": "SELECT order_id, cust_tel_no FROM src_orders",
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
            ),
            json.dumps(
                {
                    "name": "异构字段同步",
                    "source_table": "src_orders",
                    "target_table": "ods_orders",
                    "field_mappings": [
                        {
                            "source_field": "order_id",
                            "target_field": "order_id",
                            "transform": None,
                            "sensitivity_level": "L2",
                        },
                        {
                            "source_field": "cust_tel_no",
                            "target_field": "user_phone",
                            "transform": None,
                            "sensitivity_level": "L3",
                        },
                    ],
                },
                ensure_ascii=False,
            ),
        ]
    )

    graph = build_generation_graph(
        llm,
        InMemorySaver(),
        semantic_retriever=retriever,
        source_overlay=src_overlay,
        target_overlay=tgt_overlay,
        tenant_id="t1",
        project_id="p1",
    )
    result = graph.invoke(
        build_initial_state(
            run_id="run-sem-1",
            requirement="同步 src_orders 到 ods_orders",
            source=source,
            target=target,
        ),
        {"configurable": {"thread_id": "thread-sem-1"}},
    )

    assert result["gate_report"]["passed"] is True
    # 确认第 3 次调用（generate_plan）的 Prompt 确实包含了四信号语义候选证据
    plan_user_prompt = llm.calls[2][1].content
    assert "语义与多信号字段映射候选参考" in plan_user_prompt
    assert "user_phone" in plan_user_prompt

    # 验证审批反馈飞轮提取异构别名
    feedback = extract_approved_aliases(result["plan"])
    assert len(feedback.tables) == 1
    assert feedback.tables[0].name == "ods_orders"
    assert feedback.tables[0].columns[0].name == "user_phone"
    assert feedback.tables[0].columns[0].alias == ["cust_tel_no"]
