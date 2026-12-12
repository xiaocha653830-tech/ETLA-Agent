"""ETLA P0：统一元数据模型、YAML Overlay 合并、四维隔离与 PII 硬拦截测试。"""

from app.services.semantic import (
    FakeEmbeddingClient,
    InMemoryColumnSemanticStore,
    InMemoryValueCatalogStore,
    MetadataScope,
    deterministic_point_id,
    merge_profile_with_overlay,
    parse_yaml_overlay,
)

SAMPLE_YAML = """
tables:
  - name: dim_region
    role: dim
    description: 地区维度表
    columns:
      - name: region_name
        role: dimension
        description: 订单所属大区
        alias: [大区, 区域名称]
        sync: true
      - name: user_phone
        role: attribute
        description: 客户手机号
        alias: [手机号]
        sync: true
      - name: ghost_col
        role: attribute
        description: 物理库已删除的列
        alias: [幽灵列]
        sync: false
  - name: ghost_table
    role: dim
    description: 物理库不存在的表
    columns: []
"""


def _scope(tenant="t1", project="p1", ds="ds1", profile="prof1") -> MetadataScope:
    return MetadataScope(
        tenant_id=tenant,
        project_id=project,
        datasource_id=ds,
        profile_id=profile,
        engine="mysql",
    )


def test_merge_overlay_respects_physical_truth_and_blocks_pii():
    overlay = parse_yaml_overlay(SAMPLE_YAML)
    tables = [
        {
            "name": "dim_region",
            "columns": [
                {
                    "name": "region_name",
                    "type": "VARCHAR(32)",
                    "nullable": False,
                    "level": "L2",
                    "comment": "DB 原生注释",
                },
                {
                    "name": "user_phone",
                    "type": "VARCHAR(20)",
                    "nullable": True,
                    "level": "L3",
                    "category": "手机号",
                },
                {
                    "name": "ext_col_1",
                    "type": "VARCHAR(32)",
                    "nullable": True,
                    "level": "L2",
                    "comment": "扩展列原生注释",
                },
            ],
        }
    ]
    # 故意为 L3 列提供样本，且为无规律命名的 L2 列提供真实手机号，验证双层 PII 拦截
    overlay.tables[0].columns.append(
        overlay.tables[0].columns[0].model_copy(update={"name": "ext_col_1", "description": ""})
    )
    report = merge_profile_with_overlay(
        scope=_scope(),
        tables=tables,
        overlay=overlay,
        raw_enum_by_column={
            "dim_region.region_name": ["华东", "华南", "华北"],
            "dim_region.user_phone": ["13800138000", "13900139000"],
            "dim_region.ext_col_1": ["13812345678", "13987654321"],
        },
    )

    assert report.orphaned_tables == ["ghost_table"]
    assert report.orphaned_columns == ["dim_region.ghost_col"]
    assert set(report.pii_blocked_columns) == {"dim_region.user_phone", "dim_region.ext_col_1"}

    by_col = {d.column_name: d for d in report.docs}
    assert set(by_col) == {"region_name", "user_phone", "ext_col_1"}
    # L2 安全枚举保留
    assert set(by_col["region_name"].safe_enum_values) == {"华东", "华南", "华北"}
    assert by_col["region_name"].description == "订单所属大区"
    assert by_col["region_name"].aliases == ["大区", "区域名称"]
    # L3 与二次识别出 PII 的列强制为空
    assert by_col["user_phone"].safe_enum_values == []
    assert by_col["ext_col_1"].safe_enum_values == []
    # Overlay 描述为空时回落到 DB 原生 comment
    assert by_col["ext_col_1"].description == "扩展列原生注释"


def test_four_dimensional_isolation_idempotent_upsert_and_profile_gc():
    emb = FakeEmbeddingClient(dimension=64)
    col_store = InMemoryColumnSemanticStore()
    val_store = InMemoryValueCatalogStore()

    tables = [
        {
            "name": "orders",
            "columns": [
                {
                    "name": "region_name",
                    "type": "VARCHAR(32)",
                    "level": "L2",
                    "comment": "大区名称",
                }
            ],
        }
    ]
    overlay = parse_yaml_overlay(
        "tables:\n  - name: orders\n    columns:\n"
        "      - name: region_name\n        alias: [大区]\n        sync: true\n"
    )

    s_a_v1 = _scope(tenant="tA", project="p1", ds="ds1", profile="v1")
    s_a_v2 = _scope(tenant="tA", project="p1", ds="ds1", profile="v2")
    s_b_v1 = _scope(tenant="tB", project="p1", ds="ds1", profile="v1")

    for sc, vals in [
        (s_a_v1, ["华东", "华南"]),
        (s_a_v2, ["华东", "华北"]),
        (s_b_v1, ["华东", "华南"]),
    ]:
        docs = merge_profile_with_overlay(
            scope=sc,
            tables=tables,
            overlay=overlay,
            raw_enum_by_column={"orders.region_name": vals},
        ).docs
        vec_map = {}
        for d in docs:
            facets = d.facets()
            vecs = emb.embed_texts([txt for _, txt in facets])
            for (facet, _), v in zip(facets, vecs, strict=True):
                vec_map[deterministic_point_id(sc, d.table_name, d.column_name, facet)] = v
        # 重复 upsert 两次验证幂等不重复堆叠
        col_store.upsert_columns(docs, vec_map)
        col_store.upsert_columns(docs, vec_map)
        val_store.upsert_values(docs)

    q_vec = emb.embed_texts(["大区"])[0]
    hits_a_v1 = col_store.search_columns(scope=s_a_v1, query_vector=q_vec)
    assert len(hits_a_v1) == 1
    assert hits_a_v1[0].doc.scope.tenant_id == "tA"
    assert hits_a_v1[0].doc.scope.profile_id == "v1"

    # 删除 tA/v1 不影响 tA/v2 与 tB/v1
    deleted_cols = col_store.delete_by_profile(
        tenant_id="tA", project_id="p1", datasource_id="ds1", profile_id="v1"
    )
    deleted_vals = val_store.delete_by_profile(
        tenant_id="tA", project_id="p1", datasource_id="ds1", profile_id="v1"
    )
    assert deleted_cols > 0 and deleted_vals == 1
    assert col_store.search_columns(scope=s_a_v1, query_vector=q_vec) == []
    assert len(col_store.search_columns(scope=s_a_v2, query_vector=q_vec)) == 1
    assert len(col_store.search_columns(scope=s_b_v1, query_vector=q_vec)) == 1
    assert val_store.search_by_values(scope=s_a_v1, values=["华东"]) == []
    assert len(val_store.search_by_values(scope=s_a_v2, values=["华北"])) == 1
