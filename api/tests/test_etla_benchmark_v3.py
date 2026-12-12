"""ETLA P4/P5：Unified Orchestrator 意图路由与 ETLA v3 综合验收评测测试。"""

from app.services.benchmark import load_dataset, run_benchmark
from app.services.etla_orchestrator import classify_etla_intent
from app.services.semantic import (
    FakeEmbeddingClient,
    InMemoryColumnSemanticStore,
    InMemoryValueCatalogStore,
    MappingCandidateRetriever,
    MetadataScope,
    UnifiedColumnDoc,
    deterministic_point_id,
)


def test_etla_intent_routing_covers_analysis_migration_and_hybrid():
    assert classify_etla_intent("统计2025年各大区销售总额排名").intent == "analysis"
    assert classify_etla_intent("把 MySQL orders 表同步迁移到 Doris").intent == "migration"
    assert (
        classify_etla_intent("先统计订单分布占比，再把异常订单同步到 Doris").intent == "hybrid"
    )


def test_etla_v3_end_to_end_acceptance_gates():
    # 1) 既有 Benchmark v2 100% 零回归
    report = run_benchmark(load_dataset("v2"), backend="injected")
    assert report.passed is True
    assert report.guardrail_rate == 1.0

    # 2) 异构字段映射（语义别名 + 暗码值域 + 类型转换）命中率 = 100%
    src_scope = MetadataScope(
        tenant_id="t1", project_id="p1", datasource_id="s1", profile_id="sp1"
    )
    tgt_scope = MetadataScope(
        tenant_id="t1", project_id="p1", datasource_id="t1", profile_id="tp1"
    )
    src_docs = [
        UnifiedColumnDoc(
            scope=src_scope,
            table_name="src",
            column_name="f_mob",
            physical_type="VARCHAR(20)",
            sensitivity_level="L3",
            aliases=["联系电话"],
        ),
        UnifiedColumnDoc(
            scope=src_scope,
            table_name="src",
            column_name="f_area",
            physical_type="VARCHAR(16)",
            sensitivity_level="L2",
            safe_enum_values=["华东", "华南"],
        ),
    ]
    tgt_docs = [
        UnifiedColumnDoc(
            scope=tgt_scope,
            table_name="tgt",
            column_name="contact_phone",
            physical_type="VARCHAR(20)",
            sensitivity_level="L3",
            aliases=["联系电话"],
        ),
        UnifiedColumnDoc(
            scope=tgt_scope,
            table_name="tgt",
            column_name="region_name",
            physical_type="VARCHAR(32)",
            sensitivity_level="L2",
            safe_enum_values=["华东", "华南", "华北"],
        ),
    ]
    emb = FakeEmbeddingClient(dimension=64)
    col_store = InMemoryColumnSemanticStore()
    val_store = InMemoryValueCatalogStore()
    vec_map = {}
    for d in tgt_docs:
        facets = d.facets()
        for (f, _), v in zip(
            facets, emb.embed_texts([txt for _, txt in facets]), strict=True
        ):
            vec_map[deterministic_point_id(tgt_scope, "tgt", d.column_name, f)] = v
    col_store.upsert_columns(tgt_docs, vec_map)
    val_store.upsert_values(tgt_docs)

    retriever = MappingCandidateRetriever(
        embedding=emb, column_store=col_store, value_store=val_store
    )
    matrix = retriever.retrieve(
        source_docs=src_docs,
        target_docs=tgt_docs,
        target_scope=tgt_scope,
        source_table="src",
        target_table="tgt",
    )
    hits = {c.source_field: c.candidates[0].target_field for c in matrix.columns if c.candidates}
    assert hits == {"f_mob": "contact_phone", "f_area": "region_name"}
