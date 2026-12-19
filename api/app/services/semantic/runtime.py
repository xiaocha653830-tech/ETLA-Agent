"""ETLA Data Intelligence 运行时装配与语义索引生命周期管理（ETLA P1）。

完整打通生产链路：
  MetadataProfile
    → Semantic Document 构建（merge_profile_with_overlay，L3/L4 PII 硬拦截）
    → Embedding（OpenAICompatibleEmbeddingClient / FakeEmbeddingClient）
    → Qdrant / ES（或内存同构仓储）四维隔离索引
    → MappingCandidateRetriever（四信号：确定性预匹配 + 词法 + 向量 + L1/L2 值域重合）
    → ETL Generation Graph → Plan Prompt → 字段映射决策 → Gate 校验 → Config Renderer
"""

from __future__ import annotations

import logging
import threading
import uuid
from dataclasses import dataclass, field
from typing import Any

from sqlalchemy.orm import Session

from app.core.config import settings
from app.models.datasource import Datasource, MetadataProfile
from app.models.identity import Project
from app.services.semantic.embedding import EmbeddingClient, build_embedding_client
from app.services.semantic.feedback import extract_approved_aliases
from app.services.semantic.http_stores import ESValueStore, QdrantColumnStore
from app.services.semantic.models import (
    ColumnOverlay,
    MetadataScope,
    SemanticOverlay,
    TableOverlay,
)
from app.services.semantic.overlay import merge_profile_with_overlay
from app.services.semantic.retriever import MappingCandidateRetriever
from app.services.semantic.stores import (
    ColumnSemanticStore,
    InMemoryColumnSemanticStore,
    InMemoryValueCatalogStore,
    ValueCatalogStore,
    deterministic_point_id,
)

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class IndexProfileSummary:
    profile_id: str
    indexed_columns: int = 0
    indexed_vectors: int = 0
    indexed_values: int = 0
    pii_blocked_columns: list[str] = field(default_factory=list)
    deleted_previous_vectors: int = 0
    deleted_previous_values: int = 0
    degraded: bool = False
    error: str | None = None


def merge_semantic_overlays(
    base: SemanticOverlay | None, extra: SemanticOverlay | None
) -> SemanticOverlay | None:
    """将增量别名 Overlay 合并到已有 Overlay 中（去重，不破坏原描述与 role）。"""
    if base is None:
        return extra
    if extra is None:
        return base

    tables_by_name: dict[str, TableOverlay] = {
        t.name: t.model_copy(deep=True) for t in base.tables
    }
    for ext_tbl in extra.tables:
        existing = tables_by_name.get(ext_tbl.name)
        if existing is None:
            tables_by_name[ext_tbl.name] = ext_tbl.model_copy(deep=True)
            continue
        cols_by_name: dict[str, ColumnOverlay] = {
            c.name: c.model_copy(deep=True) for c in existing.columns
        }
        for ext_col in ext_tbl.columns:
            cur = cols_by_name.get(ext_col.name)
            if cur is None:
                cols_by_name[ext_col.name] = ext_col.model_copy(deep=True)
            else:
                merged_aliases = list(dict.fromkeys([*cur.alias, *ext_col.alias]))
                cols_by_name[ext_col.name] = cur.model_copy(
                    update={
                        "alias": merged_aliases,
                        "description": cur.description or ext_col.description,
                        "role": cur.role or ext_col.role,
                        "sync": cur.sync or ext_col.sync,
                    }
                )
        tables_by_name[ext_tbl.name] = existing.model_copy(
            update={"columns": list(cols_by_name.values())}
        )

    metrics = list(base.metrics)
    known_metrics = {m.name for m in metrics}
    for m in extra.metrics:
        if m.name not in known_metrics:
            metrics.append(m.model_copy(deep=True))
            known_metrics.add(m.name)

    return SemanticOverlay(tables=list(tables_by_name.values()), metrics=metrics)


class SemanticRuntime:
    """Data Intelligence 运行时：封装 Embedding、向量/值域仓储、Overlay 与检索器。"""

    def __init__(
        self,
        *,
        embedding: EmbeddingClient,
        column_store: ColumnSemanticStore,
        value_store: ValueCatalogStore,
    ) -> None:
        self.embedding = embedding
        self.column_store = column_store
        self.value_store = value_store
        self.retriever = MappingCandidateRetriever(
            embedding=embedding,
            column_store=column_store,
            value_store=value_store,
        )
        # 按 (project_id, datasource_id) 缓存项目语义词典及审批回流别名
        self._overlays: dict[tuple[str, str], SemanticOverlay] = {}
        self._indexed_profiles: set[tuple[str, str, str, str]] = set()
        self._lock = threading.Lock()

    def set_overlay(
        self, project_id: str | uuid.UUID, datasource_id: str | uuid.UUID, overlay: SemanticOverlay
    ) -> None:
        key = (str(project_id), str(datasource_id))
        with self._lock:
            self._overlays[key] = overlay

    def merge_overlay(
        self, project_id: str | uuid.UUID, datasource_id: str | uuid.UUID, extra: SemanticOverlay
    ) -> SemanticOverlay | None:
        key = (str(project_id), str(datasource_id))
        with self._lock:
            merged = merge_semantic_overlays(self._overlays.get(key), extra)
            if merged is not None:
                self._overlays[key] = merged
            return merged

    def get_overlay(
        self, project_id: str | uuid.UUID, datasource_id: str | uuid.UUID
    ) -> SemanticOverlay | None:
        return self._overlays.get((str(project_id), str(datasource_id)))

    def index_profile(
        self,
        *,
        tenant_id: str,
        project_id: str | uuid.UUID,
        datasource_id: str | uuid.UUID,
        profile_id: str | uuid.UUID,
        engine: str,
        tables: list[dict[str, Any]],
        datasource_name: str = "",
        overlay: SemanticOverlay | None = None,
        raw_enum_by_column: dict[str, list[str]] | None = None,
        previous_profile_id: str | uuid.UUID | None = None,
    ) -> IndexProfileSummary:
        """为指定 MetadataProfile 构建或增量更新语义向量与 L1/L2 安全值域索引。"""
        proj_str = str(project_id)
        ds_str = str(datasource_id)
        prof_str = str(profile_id)
        effective_overlay = overlay or self.get_overlay(proj_str, ds_str)

        scope = MetadataScope(
            tenant_id=tenant_id,
            project_id=proj_str,
            datasource_id=ds_str,
            datasource_name=datasource_name,
            profile_id=prof_str,
            engine=engine,
        )
        merged = merge_profile_with_overlay(
            scope=scope,
            tables=tables,
            overlay=effective_overlay,
            raw_enum_by_column=raw_enum_by_column,
            auto_sync_safe_enums=True,
        )

        # 收集所有待向量化 facet
        facet_entries: list[tuple[str, str]] = []
        for doc in merged.docs:
            for facet, text in doc.facets():
                pid = deterministic_point_id(scope, doc.table_name, doc.column_name, facet)
                facet_entries.append((pid, text))

        try:
            vectors_by_pid: dict[str, list[float]] = {}
            if facet_entries:
                texts = [item[1] for item in facet_entries]
                vectors = self.embedding.embed_texts(texts)
                vectors_by_pid = {
                    pid: vec
                    for (pid, _), vec in zip(facet_entries, vectors, strict=True)
                }

            vec_count = self.column_store.upsert_columns(merged.docs, vectors_by_pid)
            val_count = self.value_store.upsert_values(merged.docs)

            del_vec = 0
            del_val = 0
            if previous_profile_id and str(previous_profile_id) != prof_str:
                del_vec, del_val = self.delete_profile_index(
                    tenant_id=tenant_id,
                    project_id=proj_str,
                    datasource_id=ds_str,
                    profile_id=str(previous_profile_id),
                    engine=engine,
                )

            with self._lock:
                self._indexed_profiles.add((tenant_id, proj_str, ds_str, prof_str))

            return IndexProfileSummary(
                profile_id=prof_str,
                indexed_columns=len(merged.docs),
                indexed_vectors=vec_count,
                indexed_values=val_count,
                pii_blocked_columns=list(merged.pii_blocked_columns),
                deleted_previous_vectors=del_vec,
                deleted_previous_values=del_val,
            )
        except Exception as exc:  # noqa: BLE001 —— 外部语义基础设施故障不得阻塞元数据探查
            logger.warning(
                "语义索引构建失败，已平滑降级 [datasource=%s profile=%s]：%s",
                ds_str,
                prof_str,
                exc,
            )
            return IndexProfileSummary(
                profile_id=prof_str,
                pii_blocked_columns=list(merged.pii_blocked_columns),
                degraded=True,
                error=f"{exc.__class__.__name__}: {exc}",
            )

    def delete_profile_index(
        self,
        *,
        tenant_id: str,
        project_id: str | uuid.UUID,
        datasource_id: str | uuid.UUID,
        profile_id: str | uuid.UUID,
        engine: str | None = None,
    ) -> tuple[int, int]:
        """按四维作用域删除指定 Profile 版本的向量与值域索引。"""
        proj_str = str(project_id)
        ds_str = str(datasource_id)
        prof_str = str(profile_id)
        del_vec = self.column_store.delete_by_profile(
            tenant_id=tenant_id,
            project_id=proj_str,
            datasource_id=ds_str,
            profile_id=prof_str,
            engine=engine,
        )
        del_val = self.value_store.delete_by_profile(
            tenant_id=tenant_id,
            project_id=proj_str,
            datasource_id=ds_str,
            profile_id=prof_str,
            engine=engine,
        )
        with self._lock:
            self._indexed_profiles.discard((tenant_id, proj_str, ds_str, prof_str))
        return del_vec, del_val

    def ensure_profile_indexed(
        self,
        *,
        tenant_id: str,
        project_id: str | uuid.UUID,
        datasource_id: str | uuid.UUID,
        profile_id: str | uuid.UUID,
        engine: str,
        tables: list[dict[str, Any]],
        datasource_name: str = "",
    ) -> None:
        """若指定 Profile 尚未进入当前语义索引，按需补齐索引（防冷启动盲区）。"""
        key = (tenant_id, str(project_id), str(datasource_id), str(profile_id))
        if key in self._indexed_profiles:
            return
        self.index_profile(
            tenant_id=tenant_id,
            project_id=project_id,
            datasource_id=datasource_id,
            profile_id=profile_id,
            engine=engine,
            tables=tables,
            datasource_name=datasource_name,
        )

    def record_approved_plan_feedback(
        self,
        *,
        tenant_id: str,
        project_id: str | uuid.UUID,
        target_datasource: Datasource,
        target_profile: MetadataProfile | None,
        plan: dict[str, Any],
    ) -> IndexProfileSummary | None:
        """审批通过后将异构字段别名回流至目标数据源 Overlay 并增量刷新索引。"""
        extra = extract_approved_aliases(plan)
        if not extra.tables:
            return None
        merged = self.merge_overlay(project_id, target_datasource.id, extra)
        if target_profile is None:
            return None
        tables = (target_profile.schema_json or {}).get("tables") or []
        return self.index_profile(
            tenant_id=tenant_id,
            project_id=project_id,
            datasource_id=target_datasource.id,
            datasource_name=target_datasource.name,
            profile_id=target_profile.id,
            engine=target_datasource.type.value,
            tables=tables,
            overlay=merged,
        )


_runtime: SemanticRuntime | None = None
_runtime_lock = threading.Lock()


def get_semantic_runtime() -> SemanticRuntime:
    """获取进程级 Data Intelligence 运行时单例。"""
    global _runtime
    if _runtime is None:
        with _runtime_lock:
            if _runtime is None:
                embedding = build_embedding_client()
                if settings.semantic_store_backend == "http":
                    column_store: ColumnSemanticStore = QdrantColumnStore(
                        base_url=settings.qdrant_url,
                        collection_name=settings.qdrant_collection,
                        vector_size=embedding.dimension,
                        timeout=settings.semantic_timeout_seconds,
                    )
                    value_store: ValueCatalogStore = ESValueStore(
                        base_url=settings.es_url,
                        index_name=settings.es_value_index,
                        timeout=settings.semantic_timeout_seconds,
                    )
                else:
                    column_store = InMemoryColumnSemanticStore()
                    value_store = InMemoryValueCatalogStore()
                _runtime = SemanticRuntime(
                    embedding=embedding,
                    column_store=column_store,
                    value_store=value_store,
                )
    return _runtime


def reset_semantic_runtime(runtime: SemanticRuntime | None = None) -> None:
    """重置进程级语义运行时（供配置切换或测试注入）。"""
    global _runtime
    with _runtime_lock:
        _runtime = runtime


def resolve_project_tenant_id(db: Session, project_id: uuid.UUID) -> str:
    """读取项目所属 tenant_id；缺失时回落为 project_id 字符串确保租户隔离不串租。"""
    project = db.get(Project, project_id)
    if project is not None and str(project.tenant_id).strip():
        return str(project.tenant_id).strip()
    return str(project_id)
