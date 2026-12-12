"""Embedding 客户端协议与离线确定性替身（SPEC §4：单测零外网依赖）。"""

import hashlib
import math
from collections.abc import Sequence
from typing import Protocol


class EmbeddingClient(Protocol):
    """文本向量化客户端协议。"""

    @property
    def dimension(self) -> int: ...

    def embed_texts(self, texts: Sequence[str]) -> list[list[float]]:
        """批量向量化文本，返回与输入等长的归一化浮点向量列表。"""
        ...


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
        # 同时抽取单字（照顾中文语义词）与 2/3-gram（照顾英文词根与短语）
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
