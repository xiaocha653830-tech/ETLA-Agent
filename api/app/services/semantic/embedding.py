"""Embedding 客户端协议、真实 OpenAI 兼容实现与离线确定性替身（ETLA P1）。"""

from __future__ import annotations

import hashlib
import json
import math
from collections.abc import Callable, Sequence
from typing import Any, Protocol
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from app.core.config import settings

EmbeddingHttpTransport = Callable[
    [str, dict[str, str], dict[str, Any], float], tuple[int, dict[str, Any]]
]


class EmbeddingClient(Protocol):
    """文本向量化客户端协议。"""

    @property
    def dimension(self) -> int: ...

    def embed_texts(self, texts: Sequence[str]) -> list[list[float]]:
        """批量向量化文本，返回与输入等长的归一化浮点向量列表。"""
        ...


def _default_embedding_transport(
    url: str,
    headers: dict[str, str],
    body: dict[str, Any],
    timeout: float,
) -> tuple[int, dict[str, Any]]:
    data = json.dumps(body, ensure_ascii=False).encode("utf-8")
    req = Request(url, data=data, headers=headers, method="POST")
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


class OpenAICompatibleEmbeddingClient:
    """真实 OpenAI 兼容 Embeddings REST 客户端（支持 vLLM / Xinference / Ollama / OpenAI 等）。"""

    def __init__(
        self,
        *,
        base_url: str,
        model: str,
        dimension: int,
        api_key: str = "",
        timeout: float = 5.0,
        transport: EmbeddingHttpTransport = _default_embedding_transport,
    ) -> None:
        cleaned = base_url.strip().rstrip("/")
        if not cleaned:
            raise ValueError("embedding_base_url 不能为空")
        self._endpoint = (
            cleaned if cleaned.endswith("/embeddings") else f"{cleaned}/v1/embeddings"
        )
        self._model = model
        self._dimension = dimension
        self._api_key = api_key.strip()
        self._timeout = timeout
        self._transport = transport

    @property
    def dimension(self) -> int:
        return self._dimension

    def embed_texts(self, texts: Sequence[str]) -> list[list[float]]:
        batch = [str(t) for t in texts]
        if not batch:
            return []
        headers = {
            "Accept": "application/json",
            "Content-Type": "application/json",
        }
        if self._api_key:
            headers["Authorization"] = f"Bearer {self._api_key}"

        status_code, payload = self._transport(
            self._endpoint,
            headers,
            {"model": self._model, "input": batch},
            self._timeout,
        )
        if status_code < 200 or status_code >= 300:
            raise RuntimeError(
                f"Embedding 服务调用失败（HTTP {status_code}）：{str(payload)[:200]}"
            )
        items = payload.get("data")
        if not isinstance(items, list) or len(items) != len(batch):
            raise RuntimeError("Embedding 服务返回条数与输入不匹配")

        ordered = sorted(items, key=lambda item: int(item.get("index", 0)))
        vectors: list[list[float]] = []
        for item in ordered:
            raw_vec = item.get("embedding")
            if not isinstance(raw_vec, list) or not raw_vec:
                raise RuntimeError("Embedding 服务返回空向量")
            vec = [float(v) for v in raw_vec]
            if self._dimension and len(vec) != self._dimension:
                raise RuntimeError(
                    f"Embedding 维度不匹配：期望 {self._dimension}，实际 {len(vec)}"
                )
            vectors.append(vec)
        return vectors


class FakeEmbeddingClient:
    """基于字符 n-gram 哈希的确定性离线 Embedding 替身。

    相比随机向量，字符 2-gram / 3-gram 哈希能让中英文相似词（如「手机号」与「客户手机号」、
    ``customer_name`` 与 ``cust_name``）在离线单测中也产生有意义的余弦相似度。
    """

    def __init__(self, dimension: int = 64) -> None:
        self._dimension = dimension
        self.calls: list[list[str]] = []

    @property
    def dimension(self) -> int:
        return self._dimension

    def _encode_one(self, text: str) -> list[float]:
        vec = [0.0] * self._dimension
        normalized = (text or "").strip().lower()
        if not normalized:
            return vec

        tokens: list[str] = []
        for ch in normalized:
            if ch.isalnum():
                tokens.append(ch)
        for n in (2, 3):
            if len(normalized) >= n:
                for idx in range(len(normalized) - n + 1):
                    gram = normalized[idx : idx + n]
                    if gram.strip():
                        tokens.append(gram)

        for token in tokens:
            digest = hashlib.md5(token.encode("utf-8")).digest()  # noqa: S324
            bucket = int.from_bytes(digest[:4], "big") % self._dimension
            sign = 1.0 if digest[4] % 2 == 0 else -1.0
            vec[bucket] += sign

        norm = math.sqrt(sum(v * v for v in vec))
        if norm > 0:
            vec = [v / norm for v in vec]
        return vec

    def embed_texts(self, texts: Sequence[str]) -> list[list[float]]:
        batch = list(texts)
        self.calls.append(batch)
        return [self._encode_one(text) for text in batch]


def build_embedding_client() -> EmbeddingClient:
    """按应用配置装配 Embedding 客户端。"""
    if settings.embedding_backend == "openai_compat":
        return OpenAICompatibleEmbeddingClient(
            base_url=settings.embedding_base_url,
            model=settings.embedding_model,
            dimension=settings.embedding_dim,
            api_key=settings.embedding_api_key,
            timeout=settings.semantic_timeout_seconds,
        )
    return FakeEmbeddingClient(dimension=min(settings.embedding_dim, 64))
