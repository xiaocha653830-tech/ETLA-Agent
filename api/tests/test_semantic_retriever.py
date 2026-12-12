"""ETLA P0：四信号字段映射候选检索与熔断降级测试。"""

from app.services.semantic import (
    FakeEmbeddingClient,
    InMemoryColumnSemanticStore,
    InMemoryValueCatalogStore,
    MappingCandidateRetriever,
    MetadataScope,
    UnifiedColumnDoc,
    deterministic_point_id,
)


def _index_target(
    emb: FakeEmbeddingClient,
    col_store: InMemoryColumnSemanticStore,
    val_store: InMemoryValueCatalogStore,
    docs: list[UnifiedColumnDoc],
) -> None:
    vec_map = {}
    for d in docs:
        facets = d.facets()
        vecs = emb.embed_texts([txt for _, txt in facets])
        for (facet, _), v in zip(facets, vecs, strict=True):
            vec_map[deterministic_point_id(d.scope, d.table_name, d.column_name, facet)] = v
    col_store.upsert_columns(docs, vec_map)
    val_store.upsert_values(docs)


def test_four_signal_retriever_handles_exact_alias_cryptic_enum_and_cast():
    src_scope = MetadataScope(
        tenant_id="t1", project_id="p1", datasource_id="src1", profile_id="sp1", engine="mysql"
    )
    tgt_scope = MetadataScope(
        tenant_id="t1", project_id="p1", datasource_id="tgt1", profile_id="tp1", engine="doris"
    )

    source_docs = [
        # 1) 同名且类型兼容 -> 直接确定性锁定
        UnifiedColumnDoc(
            scope=src_scope,
            table_name="src_orders",
            column_name="order_id",
            physical_type="BIGINT",
            sensitivity_level="L2",
        ),
        # 2) 异构命名 + 业务别名 -> 向量语义命中
        UnifiedColumnDoc(
            scope=src_scope,
            table_name="src_orders",
            column_name="cust_tel_no",
            physical_type="VARCHAR(20)",
            sensitivity_level="L3",
            description="客户手机号",
            aliases=["手机号"],
        ),
        # 3) 无语义暗码列 -> L1/L2 枚举值域重合命中
        UnifiedColumnDoc(
            scope=src_scope,
            table_name="src_orders",
            column_name="c_03",
            physical_type="VARCHAR(16)",
            sensitivity_level="L2",
            safe_enum_values=["华东", "华南", "华北"],
        ),
        # 4) 同名但类型需转换（VARCHAR -> DATE）-> 推荐 cast_date
        UnifiedColumnDoc(
            scope=src_scope,
            table_name="src_orders",
            column_name="order_date",
            physical_type="VARCHAR(20)",
            sensitivity_level="L2",
            description="下单日期",
        ),
    ]
    target_docs = [
        UnifiedColumnDoc(
            scope=tgt_scope,
            table_name="ods_orders",
            column_name="order_id",
            physical_type="BIGINT",
            sensitivity_level="L2",
        ),
        UnifiedColumnDoc(
            scope=tgt_scope,
            table_name="ods_orders",
            column_name="user_phone",
            physical_type="VARCHAR(20)",
            sensitivity_level="L3",
            description="用户手机号",
            aliases=["手机号", "联系电话"],
        ),
        UnifiedColumnDoc(
            scope=tgt_scope,
            table_name="ods_orders",
            column_name="region_name",
            physical_type="VARCHAR(32)",
            sensitivity_level="L2",
            description="大区名称",
            safe_enum_values=["华东", "华南", "华北", "西南"],
        ),
        UnifiedColumnDoc(
            scope=tgt_scope,
            table_name="ods_orders",
            column_name="order_date",
            physical_type="DATE",
            sensitivity_level="L2",
            description="订单日期",
        ),
    ]

    emb = FakeEmbeddingClient(dimension=64)
    col_store = InMemoryColumnSemanticStore()
    val_store = InMemoryValueCatalogStore()
    _index_target(emb, col_store, val_store, target_docs)

    retriever = MappingCandidateRetriever(
        embedding=emb, column_store=col_store, value_store=val_store
    )
    matrix = retriever.retrieve(
        source_docs=source_docs,
        target_docs=target_docs,
        target_scope=tgt_scope,
        source_table="src_orders",
        target_table="ods_orders",
    )

    assert matrix.degraded is False
    by_src = {c.source_field: c for c in matrix.columns}

    # 1) 同名兼容直接锁定，不进入 Embedding 批次
    assert by_src["order_id"].exact_locked is True
    assert by_src["order_id"].candidates[0].target_field == "order_id"

    # 2) cust_tel_no 通过语义向量命中 user_phone
    assert by_src["cust_tel_no"].candidates[0].target_field == "user_phone"
    assert by_src["cust_tel_no"].candidates[0].sensitivity_aligned is True

    # 3) 暗码列 c_03 通过枚举值域重合命中 region_name
    assert by_src["c_03"].candidates[0].target_field == "region_name"
    assert any("枚举值域重合" in ev for ev in by_src["c_03"].candidates[0].evidence)

    # 4) order_date VARCHAR -> DATE 自动推荐 cast_date
    assert by_src["order_date"].candidates[0].target_field == "order_date"
    assert by_src["order_date"].candidates[0].recommended_transform == "cast_date"

    prompt_text = matrix.to_prompt_text()
    assert "user_phone" in prompt_text
    assert "region_name" in prompt_text
    assert "cast_date" in prompt_text


class _BrokenEmbedding:
    dimension = 64

    def embed_texts(self, texts):
        raise ConnectionError("Qdrant/Embedding 不可达")


def test_retriever_gracefully_degrades_and_opens_circuit_breaker():
    src_scope = MetadataScope(
        tenant_id="t1", project_id="p1", datasource_id="src1", profile_id="sp1"
    )
    tgt_scope = MetadataScope(
        tenant_id="t1", project_id="p1", datasource_id="tgt1", profile_id="tp1"
    )
    src_docs = [
        UnifiedColumnDoc(
            scope=src_scope, table_name="s", column_name="cust_name", physical_type="VARCHAR(32)"
        )
    ]
    tgt_docs = [
        UnifiedColumnDoc(
            scope=tgt_scope,
            table_name="t",
            column_name="customer_name",
            physical_type="VARCHAR(32)",
        )
    ]

    retriever = MappingCandidateRetriever(
        embedding=_BrokenEmbedding(),
        column_store=InMemoryColumnSemanticStore(),
        failure_threshold=2,
        cooldown_seconds=60.0,
    )
    first = retriever.retrieve(
        source_docs=src_docs,
        target_docs=tgt_docs,
        target_scope=tgt_scope,
        source_table="s",
        target_table="t",
    )
    assert first.degraded is True
    assert "不可用" in (first.degraded_reason or "")

    # 连续两次失败后熔断器打开，第三次直接短路降级
    retriever.retrieve(
        source_docs=src_docs,
        target_docs=tgt_docs,
        target_scope=tgt_scope,
        source_table="s",
        target_table="t",
    )
    third = retriever.retrieve(
        source_docs=src_docs,
        target_docs=tgt_docs,
        target_scope=tgt_scope,
        source_table="s",
        target_table="t",
    )
    assert third.degraded is True
    assert "熔断" in (third.degraded_reason or "")
