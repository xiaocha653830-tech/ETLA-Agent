"""ETLA P1-A：Data Intelligence 生产链路端到端验证。

验证：
  1. 真实 OpenAICompatibleEmbeddingClient 的请求协议与维度校验；
  2. 正常 POST /datasources/{id}/profile 自动触发语义向量 + L1/L2 安全值域索引，
     且 L3/L4 敏感列原始值绝不写入向量/值域仓储；
  3. 正常 POST /pipelines/generate API 调用（不手动注入 retriever）确实触发四信号检索，
     并将包含向量语义与字段值域重合证据的候选矩阵注入 Plan Prompt，再过 Gate 与 Renderer；
  4. 语义 Overlay 增量更新、Profile 版本删除与跨租户隔离。
"""

from __future__ import annotations

import json
import uuid

import pytest
from langgraph.checkpoint.memory import InMemorySaver

from app.api.routes import datasources as ds_route
from app.api.routes import pipelines as pipe_route
from app.models.datasource import MetadataProfile
from app.services.datasource import ColumnProfile, ProfileResult, TableProfile
from app.services.llm import FakeLLMClient
from app.services.semantic import (
    LocalEmbeddingClient,
    MetadataScope,
    OpenAICompatibleEmbeddingClient,
    get_semantic_runtime,
    reset_semantic_runtime,
)
from app.services.sensitivity import SensitivityLevel


@pytest.fixture(autouse=True)
def _clean_semantic_runtime():
    reset_semantic_runtime(None)
    yield
    reset_semantic_runtime(None)


def test_openai_compatible_embedding_client_contract():
    captured: list[tuple[str, dict, dict]] = []

    def fake_transport(url: str, headers: dict, body: dict, timeout: float):
        captured.append((url, headers, body))
        return 200, {
            "data": [
                {"index": 1, "embedding": [0.2, 0.4, 0.6, 0.8]},
                {"index": 0, "embedding": [0.1, 0.2, 0.3, 0.4]},
            ]
        }

    client = OpenAICompatibleEmbeddingClient(
        base_url="http://embed.internal:8001",
        model="bge-m3",
        dimension=4,
        api_key="sk-embed-test",
        transport=fake_transport,
    )
    vecs = client.embed_texts(["order_amt", "cust_phone"])
    assert vecs == [[0.1, 0.2, 0.3, 0.4], [0.2, 0.4, 0.6, 0.8]]
    assert captured[0][0] == "http://embed.internal:8001/v1/embeddings"
    assert captured[0][1]["Authorization"] == "Bearer sk-embed-test"
    assert captured[0][2]["model"] == "bge-m3"


def test_profile_api_triggers_indexing_and_blocks_pii_values(
    client, auth_headers, monkeypatch
):
    headers = auth_headers("di-profile@example.com")
    project = client.post("/api/v1/projects", json={"name": "DI索引项目"}, headers=headers).json()
    ds = client.post(
        "/api/v1/datasources",
        json={
            "project_id": project["id"],
            "name": "源MySQL",
            "type": "mysql",
            "config": {"host": "127.0.0.1", "port": 3306, "database": "crm"},
        },
        headers=headers,
    ).json()

    fake_profile_result = ProfileResult(
        tables=[
            TableProfile(
                name="orders",
                max_level=SensitivityLevel.L3,
                columns=[
                    ColumnProfile(
                        name="region_cd",
                        type="VARCHAR(32)",
                        nullable=False,
                        level=SensitivityLevel.L2,
                        category="general",
                        matched_by="default",
                        samples=["EAST", "SOUTH", "NORTH"],
                        comment="大区编码",
                    ),
                    ColumnProfile(
                        name="user_phone",
                        type="VARCHAR(20)",
                        nullable=True,
                        level=SensitivityLevel.L3,
                        category="phone",
                        matched_by="name",
                        samples=["138****8001", "139****9002"],
                        comment="客户手机号",
                    ),
                ],
            )
        ],
        max_level=SensitivityLevel.L3,
    )

    class _DummyEngine:
        def dispose(self):
            pass

    monkeypatch.setattr(ds_route, "build_engine", lambda _spec: _DummyEngine())
    monkeypatch.setattr(ds_route, "SqlAlchemyMetadataSource", lambda _e, schema=None: object())
    monkeypatch.setattr(
        ds_route, "profile_datasource", lambda _s, **_kw: fake_profile_result
    )

    resp = client.post(f"/api/v1/datasources/{ds['id']}/profile", headers=headers)
    assert resp.status_code == 200, resp.text
    prof = resp.json()

    runtime = get_semantic_runtime()
    scope = MetadataScope(
        tenant_id=project["tenant_id"],
        project_id=project["id"],
        datasource_id=ds["id"],
        profile_id=prof["id"],
        engine="mysql",
    )

    # 1) L1/L2 枚举值已进入值域仓储
    hits = runtime.value_store.search_by_values(
        scope=scope, values=["EAST", "SOUTH"], table_name="orders"
    )
    assert len(hits) == 1
    assert hits[0].column_name == "region_cd"

    # 2) L3 敏感列绝不写入值域仓储
    pii_hits = runtime.value_store.search_by_values(
        scope=scope, values=["138****8001"], table_name="orders"
    )
    assert pii_hits == []

    # 3) 跨租户不可检索到该索引
    other_scope = scope.model_copy(update={"tenant_id": "other-tenant"})
    assert (
        runtime.value_store.search_by_values(
            scope=other_scope, values=["EAST", "SOUTH"], table_name="orders"
        )
        == []
    )

    # 4) 按 Profile 版本删除语义索引
    del_resp = client.delete(
        f"/api/v1/datasources/{ds['id']}/profiles/{prof['id']}/semantic-index",
        headers=headers,
    )
    assert del_resp.status_code == 200
    assert del_resp.json()["deleted_vectors"] >= 2
    assert (
        runtime.value_store.search_by_values(
            scope=scope, values=["EAST", "SOUTH"], table_name="orders"
        )
        == []
    )


def test_generate_pipeline_api_automatically_runs_semantic_retrieval_with_value_evidence(
    client, session_factory, auth_headers, monkeypatch
):
    """端到端证明：正常调用 POST /api/v1/pipelines/generate 自动注入语义检索与值域证据。"""
    headers = auth_headers("di-gen@example.com")
    project = client.post("/api/v1/projects", json={"name": "DI生成项目"}, headers=headers).json()

    src_ds = client.post(
        "/api/v1/datasources",
        json={
            "project_id": project["id"],
            "name": "业务库",
            "type": "mysql",
            "config": {"host": "127.0.0.1", "port": 3306, "database": "biz"},
        },
        headers=headers,
    ).json()
    tgt_ds = client.post(
        "/api/v1/datasources",
        json={
            "project_id": project["id"],
            "name": "数仓Doris",
            "type": "doris",
            "config": {"host": "127.0.0.1", "port": 9030, "database": "dw"},
        },
        headers=headers,
    ).json()

    # 构造源/目标 MetadataProfile，其中暗码列 f_01 与 region_code 具有相同 L2 安全值域
    with session_factory() as db:
        src_profile = MetadataProfile(
            datasource_id=uuid.UUID(src_ds["id"]),
            schema_json={
                "tables": [
                    {
                        "name": "src_orders",
                        "max_level": "L2",
                        "columns": [
                            {"name": "order_id", "type": "BIGINT", "level": "L1"},
                            {
                                "name": "f_01",
                                "type": "VARCHAR(32)",
                                "level": "L2",
                                "samples": ["EAST", "SOUTH", "NORTH"],
                            },
                        ],
                    }
                ]
            },
            sensitivity_tags={},
            max_level="L2",
            tables_scanned=1,
        )
        tgt_profile = MetadataProfile(
            datasource_id=uuid.UUID(tgt_ds["id"]),
            schema_json={
                "tables": [
                    {
                        "name": "dwd_orders",
                        "max_level": "L2",
                        "columns": [
                            {"name": "order_id", "type": "BIGINT", "level": "L1"},
                            {
                                "name": "region_code",
                                "type": "VARCHAR(32)",
                                "level": "L2",
                                "samples": ["EAST", "SOUTH", "NORTH"],
                            },
                        ],
                    }
                ]
            },
            sensitivity_tags={},
            max_level="L2",
            tables_scanned=1,
        )
        db.add_all([src_profile, tgt_profile])
        db.commit()

    # 通过正常 API 配置目标表语义词典（会自动触发增量索引）
    ov_resp = client.put(
        f"/api/v1/datasources/{tgt_ds['id']}/semantic-overlay",
        json={
            "tables": [
                {
                    "name": "dwd_orders",
                    "columns": [
                        {
                            "name": "region_code",
                            "description": "销售大区代码",
                            "alias": ["大区编码", "area_cd"],
                            "sync": True,
                        }
                    ],
                }
            ]
        },
        headers=headers,
    )
    assert ov_resp.status_code == 200, ov_resp.text
    assert ov_resp.json()["index_summary"]["indexed_values"] >= 3

    fake_llm = FakeLLMClient(
        [
            # 1) parse_requirement
            json.dumps(
                {
                    "understood": "同步订单表到大区宽表",
                    "source_table": "src_orders",
                    "target_table": "dwd_orders",
                    "need_clarification": [],
                },
                ensure_ascii=False,
            ),
            # 2) match_operators
            json.dumps(
                {
                    "supported": True,
                    "steps": [
                        {
                            "step_id": "src",
                            "operator_id": "seatunnel.source.Jdbc",
                            "role": "source",
                            "attributes": {
                                "url": "jdbc:mysql://127.0.0.1:3306/biz",
                                "driver": "com.mysql.cj.jdbc.Driver",
                                "query": "SELECT order_id, f_01 FROM src_orders",
                            },
                        },
                        {
                            "step_id": "sink",
                            "operator_id": "seatunnel.sink.Doris",
                            "role": "sink",
                            "attributes": {
                                "fenodes": "127.0.0.1:8030",
                                "database": "dw",
                                "table": "dwd_orders",
                            },
                        },
                    ],
                },
                ensure_ascii=False,
            ),
            # 3) generate_plan
            json.dumps(
                {
                    "name": "订单大区同步",
                    "description": "将 src_orders 同步到 dwd_orders",
                    "source_table": "src_orders",
                    "target_table": "dwd_orders",
                    "field_mappings": [
                        {"source_field": "order_id", "target_field": "order_id", "transform": None},
                        {"source_field": "f_01", "target_field": "region_code", "transform": None},
                    ],
                    "unmapped_source_fields": [],
                    "warnings": [],
                },
                ensure_ascii=False,
            ),
        ]
    )

    monkeypatch.setattr(pipe_route, "get_llm_client", lambda: fake_llm)
    monkeypatch.setattr(pipe_route, "get_checkpointer", lambda: InMemorySaver())

    gen_resp = client.post(
        "/api/v1/pipelines/generate",
        json={
            "project_id": project["id"],
            "requirement": "把 src_orders 的订单和大区编码同步到 dwd_orders",
            "source_datasource_id": src_ds["id"],
            "target_datasource_id": tgt_ds["id"],
        },
        headers=headers,
    )
    assert gen_resp.status_code == 201, gen_resp.text
    body = gen_resp.json()
    assert body["status"] == "succeeded"
    assert body["semantic_retrieval_used"] is True
    assert body["semantic_candidate_count"] >= 2
    assert body["gate_report"]["passed"] is True
    assert body["config"]["content"]

    # 关键实证：检查发给 generate_plan 的真实 Prompt 中确实注入了语义候选矩阵与值域重合证据
    plan_call_messages = fake_llm.calls[2]
    user_prompt = "\n".join(m.content for m in plan_call_messages if m.role == "user")
    assert "语义与多信号字段映射候选参考" in user_prompt
    assert "region_code" in user_prompt
    assert "枚举值域重合100%" in user_prompt


def test_local_embedding_client_validates_model_path(tmp_path):
    with pytest.raises(ValueError, match="embedding_model_path 不能为空"):
        LocalEmbeddingClient(model_path="")

    with pytest.raises(ValueError, match="目录不存在"):
        LocalEmbeddingClient(model_path=str(tmp_path / "non-existent-bge-m3"))
