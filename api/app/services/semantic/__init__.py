"""ETLA 统一元数据与语义知识底座（P0）。

核心纪律：
  1. 动态 ``MetadataProfile`` 是唯一物理真值；语义 Overlay 只做增强，绝不伪造幽灵列；
  2. 所有索引与检索强制携带四维隔离键（tenant / project / datasource / profile）；
  3. L3/L4 敏感列严禁入值域索引；L1/L2 枚举值入库前二次过敏感识别；
  4. 外部存储不可用时熔断并平滑降级，绝不阻塞 ETL 主链路。
"""

from app.services.semantic.embedding import (
    EmbeddingClient,
    FakeEmbeddingClient,
    LocalEmbeddingClient,
    OpenAICompatibleEmbeddingClient,
    build_embedding_client,
)
from app.services.semantic.models import (
    ColumnOverlay,
    MappingCandidate,
    MappingCandidateMatrix,
    MetadataScope,
    MetricOverlay,
    SemanticOverlay,
    SourceColumnCandidates,
    TableOverlay,
    UnifiedColumnDoc,
)
from app.services.semantic.overlay import (
    extract_safe_enum_candidates_from_tables,
    merge_profile_with_overlay,
    parse_yaml_overlay,
)
from app.services.semantic.retriever import MappingCandidateRetriever
from app.services.semantic.runtime import (
    IndexProfileSummary,
    SemanticRuntime,
    get_semantic_runtime,
    merge_semantic_overlays,
    reset_semantic_runtime,
    resolve_project_tenant_id,
)
from app.services.semantic.stores import (
    ColumnSemanticStore,
    InMemoryColumnSemanticStore,
    InMemoryValueCatalogStore,
    ValueCatalogStore,
    deterministic_point_id,
)

__all__ = [
    "ColumnOverlay",
    "ColumnSemanticStore",
    "EmbeddingClient",
    "FakeEmbeddingClient",
    "InMemoryColumnSemanticStore",
    "InMemoryValueCatalogStore",
    "IndexProfileSummary",
    "LocalEmbeddingClient",
    "MappingCandidate",
    "MappingCandidateMatrix",
    "MappingCandidateRetriever",
    "MetadataScope",
    "MetricOverlay",
    "OpenAICompatibleEmbeddingClient",
    "SemanticOverlay",
    "SemanticRuntime",
    "SourceColumnCandidates",
    "TableOverlay",
    "UnifiedColumnDoc",
    "ValueCatalogStore",
    "build_embedding_client",
    "deterministic_point_id",
    "extract_safe_enum_candidates_from_tables",
    "get_semantic_runtime",
    "merge_profile_with_overlay",
    "merge_semantic_overlays",
    "parse_yaml_overlay",
    "reset_semantic_runtime",
    "resolve_project_tenant_id",
]
