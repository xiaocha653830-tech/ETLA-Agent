"""语义向量仓储与安全值域仓储协议 + 内存实现（严格四维隔离，零删库）。"""

import math
import uuid
from dataclasses import dataclass
from typing import Protocol

from app.services.semantic.models import MetadataScope, UnifiedColumnDoc


def deterministic_point_id(
    scope: MetadataScope, table_name: str, column_name: str, facet: str
) -> str:
    """确定性 UUIDv5 点位 ID，保证同一版本重复索引幂等覆盖而非堆叠脏数据。"""
    key = (
        f"{scope.tenant_id}:{scope.project_id}:{scope.datasource_id}:"
        f"{scope.profile_id}:{table_name}:{column_name}:{facet}"
    )
    return str(uuid.uuid5(uuid.NAMESPACE_DNS, key))


@dataclass(frozen=True)
class ColumnSearchHit:
    doc: UnifiedColumnDoc
    score: float
    matched_facet: str
    matched_text: str


@dataclass(frozen=True)
class ValueSearchHit:
    table_name: str
    column_name: str
    matched_values: list[str]
    overlap_ratio: float


class ColumnSemanticStore(Protocol):
    """列语义向量仓储协议（生产对接 Qdrant，单测用 InMemory）。"""

    def upsert_columns(
        self,
        docs: list[UnifiedColumnDoc],
        vectors_by_point_id: dict[str, list[float]],
    ) -> int: ...

    def search_columns(
        self,
        *,
        scope: MetadataScope,
        query_vector: list[float],
        table_name: str | None = None,
        top_k: int = 5,
        score_threshold: float = 0.25,
    ) -> list[ColumnSearchHit]: ...

    def delete_by_profile(
        self,
        *,
        tenant_id: str,
        project_id: str,
        datasource_id: str,
        profile_id: str,
        engine: str | None = None,
    ) -> int: ...


class ValueCatalogStore(Protocol):
    """L1/L2 低基数安全枚举值仓储协议（生产对接 Elasticsearch，单测用 InMemory）。"""

    def upsert_values(self, docs: list[UnifiedColumnDoc]) -> int: ...

    def search_by_values(
        self,
        *,
        scope: MetadataScope,
        values: list[str],
        table_name: str | None = None,
        top_k: int = 5,
    ) -> list[ValueSearchHit]: ...

    def delete_by_profile(
        self,
        *,
        tenant_id: str,
        project_id: str,
        datasource_id: str,
        profile_id: str,
        engine: str | None = None,
    ) -> int: ...


def _cosine(a: list[float], b: list[float]) -> float:
    if not a or len(a) != len(b):
        return 0.0
    dot = sum(x * y for x, y in zip(a, b, strict=True))
    na = math.sqrt(sum(x * x for x in a))
    nb = math.sqrt(sum(y * y for y in b))
    if na == 0.0 or nb == 0.0:
        return 0.0
    return max(0.0, min(1.0, dot / (na * nb)))


def _scope_matches(doc_scope: MetadataScope, target_scope: MetadataScope) -> bool:
    return (
        doc_scope.tenant_id == target_scope.tenant_id
        and doc_scope.project_id == target_scope.project_id
        and doc_scope.datasource_id == target_scope.datasource_id
        and doc_scope.profile_id == target_scope.profile_id
    )


@dataclass(frozen=True)
class _StoredPoint:
    point_id: str
    doc: UnifiedColumnDoc
    facet: str
    text: str
    vector: list[float]


class InMemoryColumnSemanticStore:
    """内存版列语义向量仓储：行为与 Qdrant 四维 Filter 保持同构。"""

    def __init__(self) -> None:
        self._points: dict[str, _StoredPoint] = {}

    def upsert_columns(
        self,
        docs: list[UnifiedColumnDoc],
        vectors_by_point_id: dict[str, list[float]],
    ) -> int:
        count = 0
        for doc in docs:
            for facet, text in doc.facets():
                pid = deterministic_point_id(doc.scope, doc.table_name, doc.column_name, facet)
                vector = vectors_by_point_id.get(pid)
                if vector is None:
                    continue
                self._points[pid] = _StoredPoint(
                    point_id=pid,
                    doc=doc,
                    facet=facet,
                    text=text,
                    vector=vector,
                )
                count += 1
        return count

    def search_columns(
        self,
        *,
        scope: MetadataScope,
        query_vector: list[float],
        table_name: str | None = None,
        top_k: int = 5,
        score_threshold: float = 0.25,
    ) -> list[ColumnSearchHit]:
        best_by_col: dict[tuple[str, str], ColumnSearchHit] = {}
        for pt in self._points.values():
            if not _scope_matches(pt.doc.scope, scope):
                continue
            if table_name is not None and pt.doc.table_name != table_name:
                continue
            score = _cosine(query_vector, pt.vector)
            if score < score_threshold:
                continue
            key = (pt.doc.table_name, pt.doc.column_name)
            prev = best_by_col.get(key)
            if prev is None or score > prev.score:
                best_by_col[key] = ColumnSearchHit(
                    doc=pt.doc,
                    score=round(score, 4),
                    matched_facet=pt.facet,
                    matched_text=pt.text,
                )
        ranked = sorted(best_by_col.values(), key=lambda h: h.score, reverse=True)
        return ranked[:top_k]

    def delete_by_profile(
        self,
        *,
        tenant_id: str,
        project_id: str,
        datasource_id: str,
        profile_id: str,
        engine: str | None = None,
    ) -> int:
        _ = engine
        to_delete = [
            pid
            for pid, pt in self._points.items()
            if pt.doc.scope.tenant_id == tenant_id
            and pt.doc.scope.project_id == project_id
            and pt.doc.scope.datasource_id == datasource_id
            and pt.doc.scope.profile_id == profile_id
        ]
        for pid in to_delete:
            del self._points[pid]
        return len(to_delete)


class InMemoryValueCatalogStore:
    """内存版 L1/L2 安全枚举值仓储：行为与 ES 四维 ``bool.filter`` 同构。"""

    def __init__(self) -> None:
        # key: (tenant_id, project_id, datasource_id, profile_id, table_name, column_name)
        self._values: dict[tuple[str, str, str, str, str, str], set[str]] = {}

    def upsert_values(self, docs: list[UnifiedColumnDoc]) -> int:
        written = 0
        for doc in docs:
            # 纵深防御：即使调用方忘记过滤，仓储层也拒绝 L3/L4 写入值域索引
            if doc.sensitivity_level in ("L3", "L4") or not doc.safe_enum_values:
                continue
            key = (
                doc.scope.tenant_id,
                doc.scope.project_id,
                doc.scope.datasource_id,
                doc.scope.profile_id,
                doc.table_name,
                doc.column_name,
            )
            self._values[key] = set(doc.safe_enum_values)
            written += len(doc.safe_enum_values)
        return written

    def search_by_values(
        self,
        *,
        scope: MetadataScope,
        values: list[str],
        table_name: str | None = None,
        top_k: int = 5,
    ) -> list[ValueSearchHit]:
        query_set = {str(v).strip() for v in values if str(v).strip()}
        if not query_set:
            return []
        hits: list[ValueSearchHit] = []
        for key, stored in self._values.items():
            t_id, p_id, ds_id, prof_id, tbl, col = key
            if (t_id, p_id, ds_id, prof_id) != (
                scope.tenant_id,
                scope.project_id,
                scope.datasource_id,
                scope.profile_id,
            ):
                continue
            if table_name is not None and tbl != table_name:
                continue
            matched = sorted(query_set & stored)
            if not matched:
                continue
            ratio = len(matched) / len(query_set)
            hits.append(
                ValueSearchHit(
                    table_name=tbl,
                    column_name=col,
                    matched_values=matched[:5],
                    overlap_ratio=round(ratio, 4),
                )
            )
        hits.sort(key=lambda h: h.overlap_ratio, reverse=True)
        return hits[:top_k]

    def delete_by_profile(
        self,
        *,
        tenant_id: str,
        project_id: str,
        datasource_id: str,
        profile_id: str,
        engine: str | None = None,
    ) -> int:
        _ = engine
        to_delete = [
            key
            for key in self._values
            if key[:4] == (tenant_id, project_id, datasource_id, profile_id)
        ]
        for key in to_delete:
            del self._values[key]
        return len(to_delete)
