"""Qdrant 与 Elasticsearch 生产级四维隔离增量仓储（ETLA P3）。

零额外 SDK 强依赖（使用标准库 ``urllib.request`` 走官方 REST API，可注入传输替身单测）：
  - **绝不调用 delete_collection / indices.delete**；
  - Qdrant：建集合 + 五个 Keyword Payload Index（tenant / project / datasource / profile / table）；
  - ES：修复 Data-Agent ``index: False`` 缺陷，四维隔离键全部 ``keyword + index: true``；
  - 每次查询强制注入四维过滤，且支持按 ``profile_id`` 定向 GC 删除。
"""

import hashlib
import json
import re
from collections.abc import Callable
from typing import Any
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from app.services.semantic.models import MetadataScope, UnifiedColumnDoc
from app.services.semantic.stores import (
    ColumnSearchHit,
    ValueSearchHit,
    deterministic_point_id,
)

HttpTransport = Callable[[str, str, dict[str, Any] | str | None, float], tuple[int, dict[str, Any]]]


def _engine_suffix(engine: str | None) -> str:
    """将数据源引擎名规整为安全的集合/索引后缀（如 mysql / postgresql / doris）。"""
    raw = re.sub(r"[^a-z0-9_]+", "_", str(engine or "").strip().lower()).strip("_")
    if not raw or raw == "unknown":
        return ""
    return raw


def default_http_transport(
    method: str,
    url: str,
    body: dict[str, Any] | str | None,
    timeout: float,
) -> tuple[int, dict[str, Any]]:
    data: bytes | None = None
    headers = {"Accept": "application/json"}
    if isinstance(body, str):
        data = body.encode("utf-8")
        headers["Content-Type"] = "application/x-ndjson"
    elif body is not None:
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json"

    req = Request(url, data=data, headers=headers, method=method)
    try:
        with urlopen(req, timeout=timeout) as resp:  # noqa: S310
            raw = resp.read().decode("utf-8") or "{}"
            return int(resp.status), json.loads(raw)
    except HTTPError as exc:
        raw = exc.read().decode("utf-8", errors="replace") or "{}"
        try:
            payload = json.loads(raw)
        except json.JSONDecodeError:
            payload = {"error": raw[:300]}
        return int(exc.code), payload


class QdrantColumnStore:
    """Qdrant REST 适配器：按引擎分集合 + 四维 Filter 检索 + 确定性 UUIDv5 增量更新。"""

    def __init__(
        self,
        *,
        base_url: str,
        collection_name: str,
        vector_size: int,
        timeout: float = 1.5,
        partition_by_engine: bool = True,
        transport: HttpTransport = default_http_transport,
    ) -> None:
        self._base = base_url.rstrip("/")
        self._collection = collection_name
        self._vector_size = vector_size
        self._timeout = timeout
        self._partition_by_engine = partition_by_engine
        self._transport = transport
        self._initialized_collections: set[str] = set()

    def collection_for(self, engine: str | None = None) -> str:
        """按引擎类型解析物理集合名（如 etl_columns_v1_mysql / _postgresql / _doris）。"""
        if not self._partition_by_engine:
            return self._collection
        suffix = _engine_suffix(engine)
        return f"{self._collection}_{suffix}" if suffix else self._collection

    def ensure_collection(self, engine: str | None = None) -> str:
        """幂等建集合与 Payload 索引；已存在时绝不删除重建。"""
        coll = self.collection_for(engine)
        if coll in self._initialized_collections:
            return coll
        status, _ = self._transport(
            "GET", f"{self._base}/collections/{coll}", None, self._timeout
        )
        if status == 404:
            self._transport(
                "PUT",
                f"{self._base}/collections/{coll}",
                {"vectors": {"size": self._vector_size, "distance": "Cosine"}},
                self._timeout,
            )
            for field in (
                "tenant_id",
                "project_id",
                "datasource_id",
                "datasource_name",
                "profile_id",
                "engine",
                "table_name",
            ):
                self._transport(
                    "PUT",
                    f"{self._base}/collections/{coll}/index",
                    {"field_name": field, "field_schema": "keyword"},
                    self._timeout,
                )
        self._initialized_collections.add(coll)
        return coll

    def upsert_columns(
        self,
        docs: list[UnifiedColumnDoc],
        vectors_by_point_id: dict[str, list[float]],
    ) -> int:
        grouped: dict[str, list[dict[str, Any]]] = {}
        for doc in docs:
            coll = self.ensure_collection(doc.scope.engine)
            bucket = grouped.setdefault(coll, [])
            for facet, text in doc.facets():
                pid = deterministic_point_id(doc.scope, doc.table_name, doc.column_name, facet)
                vec = vectors_by_point_id.get(pid)
                if vec is None:
                    continue
                bucket.append(
                    {
                        "id": pid,
                        "vector": vec,
                        "payload": {
                            "tenant_id": doc.scope.tenant_id,
                            "project_id": doc.scope.project_id,
                            "datasource_id": doc.scope.datasource_id,
                            "datasource_name": doc.scope.datasource_name,
                            "profile_id": doc.scope.profile_id,
                            "engine": doc.scope.engine,
                            "table_name": doc.table_name,
                            "column_name": doc.column_name,
                            "physical_type": doc.physical_type,
                            "nullable": doc.nullable,
                            "sensitivity_level": doc.sensitivity_level,
                            "sensitivity_category": doc.sensitivity_category,
                            "role": doc.role,
                            "description": doc.description,
                            "aliases": doc.aliases,
                            "content_hash": doc.content_hash,
                            "facet": facet,
                            "facet_text": text,
                        },
                    }
                )
        total = 0
        for coll, points in grouped.items():
            if not points:
                continue
            self._transport(
                "PUT",
                f"{self._base}/collections/{coll}/points?wait=true",
                {"points": points},
                self._timeout,
            )
            total += len(points)
        return total

    def search_columns(
        self,
        *,
        scope: MetadataScope,
        query_vector: list[float],
        table_name: str | None = None,
        top_k: int = 5,
        score_threshold: float = 0.25,
    ) -> list[ColumnSearchHit]:
        coll = self.collection_for(scope.engine)
        must: list[dict[str, Any]] = [
            {"key": "tenant_id", "match": {"value": scope.tenant_id}},
            {"key": "project_id", "match": {"value": scope.project_id}},
            {"key": "datasource_id", "match": {"value": scope.datasource_id}},
            {"key": "profile_id", "match": {"value": scope.profile_id}},
        ]
        if table_name is not None:
            must.append({"key": "table_name", "match": {"value": table_name}})

        _, resp = self._transport(
            "POST",
            f"{self._base}/collections/{coll}/points/search",
            {
                "vector": query_vector,
                "filter": {"must": must},
                "limit": top_k * 3,
                "score_threshold": score_threshold,
                "with_payload": True,
            },
            self._timeout,
        )
        best: dict[tuple[str, str], ColumnSearchHit] = {}
        for item in resp.get("result") or []:
            pl = item.get("payload") or {}
            doc = UnifiedColumnDoc(
                scope=MetadataScope(
                    tenant_id=str(pl["tenant_id"]),
                    project_id=str(pl["project_id"]),
                    datasource_id=str(pl["datasource_id"]),
                    datasource_name=str(pl.get("datasource_name") or ""),
                    profile_id=str(pl["profile_id"]),
                    engine=str(pl.get("engine") or "unknown"),
                ),
                table_name=str(pl["table_name"]),
                column_name=str(pl["column_name"]),
                physical_type=str(pl.get("physical_type") or ""),
                nullable=bool(pl.get("nullable", True)),
                sensitivity_level=pl.get("sensitivity_level") or "L2",
                sensitivity_category=pl.get("sensitivity_category"),
                role=pl.get("role"),
                description=str(pl.get("description") or ""),
                aliases=list(pl.get("aliases") or []),
                content_hash=str(pl.get("content_hash") or ""),
            )
            key = (doc.table_name, doc.column_name)
            score = round(float(item.get("score") or 0.0), 4)
            if key not in best or score > best[key].score:
                best[key] = ColumnSearchHit(
                    doc=doc,
                    score=score,
                    matched_facet=str(pl.get("facet") or "name"),
                    matched_text=str(pl.get("facet_text") or doc.column_name),
                )
        return sorted(best.values(), key=lambda h: h.score, reverse=True)[:top_k]

    def delete_by_profile(
        self,
        *,
        tenant_id: str,
        project_id: str,
        datasource_id: str,
        profile_id: str,
        engine: str | None = None,
    ) -> int:
        targets = (
            [self.collection_for(engine)]
            if engine
            else sorted(self._initialized_collections | {self._collection})
        )
        for coll in targets:
            self._transport(
                "POST",
                f"{self._base}/collections/{coll}/points/delete?wait=true",
                {
                    "filter": {
                        "must": [
                            {"key": "tenant_id", "match": {"value": tenant_id}},
                            {"key": "project_id", "match": {"value": project_id}},
                            {"key": "datasource_id", "match": {"value": datasource_id}},
                            {"key": "profile_id", "match": {"value": profile_id}},
                        ]
                    }
                },
                self._timeout,
            )
        return len(targets)


class ESValueStore:
    """Elasticsearch REST 适配器：按引擎分索引 + 仅 L1/L2 枚举值 + 四维 keyword 过滤。"""

    def __init__(
        self,
        *,
        base_url: str,
        index_name: str = "etl_value_catalog_v1",
        timeout: float = 1.5,
        partition_by_engine: bool = True,
        transport: HttpTransport = default_http_transport,
    ) -> None:
        self._base = base_url.rstrip("/")
        self._index = index_name
        self._timeout = timeout
        self._partition_by_engine = partition_by_engine
        self._transport = transport
        self._initialized_indices: set[str] = set()

    def index_for(self, engine: str | None = None) -> str:
        """按引擎类型解析物理索引名（如 etl_value_catalog_v1_mysql / _postgresql / _doris）。"""
        if not self._partition_by_engine:
            return self._index
        suffix = _engine_suffix(engine)
        return f"{self._index}_{suffix}" if suffix else self._index

    def ensure_index(self, engine: str | None = None) -> str:
        idx = self.index_for(engine)
        if idx in self._initialized_indices:
            return idx
        status, _ = self._transport("HEAD", f"{self._base}/{idx}", None, self._timeout)
        if status == 404:
            self._transport(
                "PUT",
                f"{self._base}/{idx}",
                {
                    "mappings": {
                        "dynamic": False,
                        "properties": {
                            "tenant_id": {"type": "keyword"},
                            "project_id": {"type": "keyword"},
                            "datasource_id": {"type": "keyword"},
                            "datasource_name": {"type": "keyword"},
                            "engine": {"type": "keyword"},
                            "profile_id": {"type": "keyword"},
                            "table_name": {"type": "keyword"},
                            "column_name": {"type": "keyword"},
                            "value": {
                                "type": "text",
                                "fields": {"raw": {"type": "keyword"}},
                            },
                        },
                    }
                },
                self._timeout,
            )
        self._initialized_indices.add(idx)
        return idx

    def upsert_values(self, docs: list[UnifiedColumnDoc]) -> int:
        lines: list[str] = []
        count = 0
        for doc in docs:
            if doc.sensitivity_level in ("L3", "L4") or not doc.safe_enum_values:
                continue
            idx = self.ensure_index(doc.scope.engine)
            for val in doc.safe_enum_values:
                raw_id = (
                    f"{doc.scope.tenant_id}:{doc.scope.project_id}:{doc.scope.datasource_id}:"
                    f"{doc.scope.profile_id}:{doc.table_name}:{doc.column_name}:{val}"
                )
                doc_id = hashlib.sha256(raw_id.encode("utf-8")).hexdigest()[:32]
                lines.append(json.dumps({"index": {"_index": idx, "_id": doc_id}}))
                lines.append(
                    json.dumps(
                        {
                            "tenant_id": doc.scope.tenant_id,
                            "project_id": doc.scope.project_id,
                            "datasource_id": doc.scope.datasource_id,
                            "datasource_name": doc.scope.datasource_name,
                            "engine": doc.scope.engine,
                            "profile_id": doc.scope.profile_id,
                            "table_name": doc.table_name,
                            "column_name": doc.column_name,
                            "value": val,
                        },
                        ensure_ascii=False,
                    )
                )
                count += 1
        if not lines:
            return 0
        self._transport(
            "POST",
            f"{self._base}/_bulk?refresh=false",
            "\n".join(lines) + "\n",
            self._timeout,
        )
        return count

    def search_by_values(
        self,
        *,
        scope: MetadataScope,
        values: list[str],
        table_name: str | None = None,
        top_k: int = 5,
    ) -> list[ValueSearchHit]:
        cleaned = sorted({str(v).strip() for v in values if str(v).strip()})
        if not cleaned:
            return []
        idx = self.index_for(scope.engine)
        filters: list[dict[str, Any]] = [
            {"term": {"tenant_id": scope.tenant_id}},
            {"term": {"project_id": scope.project_id}},
            {"term": {"datasource_id": scope.datasource_id}},
            {"term": {"profile_id": scope.profile_id}},
            {"terms": {"value.raw": cleaned[:50]}},
        ]
        if table_name is not None:
            filters.append({"term": {"table_name": table_name}})

        _, resp = self._transport(
            "POST",
            f"{self._base}/{idx}/_search",
            {"size": 200, "query": {"bool": {"filter": filters}}},
            self._timeout,
        )
        by_col: dict[tuple[str, str], set[str]] = {}
        for hit in (resp.get("hits") or {}).get("hits") or []:
            src = hit.get("_source") or {}
            key = (str(src.get("table_name") or ""), str(src.get("column_name") or ""))
            by_col.setdefault(key, set()).add(str(src.get("value") or ""))

        results = [
            ValueSearchHit(
                table_name=tbl,
                column_name=col,
                matched_values=sorted(vals)[:5],
                overlap_ratio=round(len(vals) / len(cleaned), 4),
            )
            for (tbl, col), vals in by_col.items()
            if tbl and col
        ]
        results.sort(key=lambda h: h.overlap_ratio, reverse=True)
        return results[:top_k]

    def delete_by_profile(
        self,
        *,
        tenant_id: str,
        project_id: str,
        datasource_id: str,
        profile_id: str,
        engine: str | None = None,
    ) -> int:
        targets = (
            [self.index_for(engine)]
            if engine
            else sorted(self._initialized_indices | {self._index})
        )
        deleted_total = 0
        for idx in targets:
            _, resp = self._transport(
                "POST",
                f"{self._base}/{idx}/_delete_by_query",
                {
                    "query": {
                        "bool": {
                            "filter": [
                                {"term": {"tenant_id": tenant_id}},
                                {"term": {"project_id": project_id}},
                                {"term": {"datasource_id": datasource_id}},
                                {"term": {"profile_id": profile_id}},
                            ]
                        }
                    }
                },
                self._timeout,
            )
            deleted_total += int(resp.get("deleted") or 0)
        return deleted_total
