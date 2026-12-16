"""Embedding 客户端协议、真实 OpenAI 兼容实现与离线确定性替身（ETLA P1）。"""

from __future__ import annotations

import hashlib
import json
import math
import threading
from collections.abc import Callable, Sequence
from pathlib import Path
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


class LocalEmbeddingClient:
    """本地模型 Embedding 客户端（优先 ONNX Runtime，无 ONNX 时回退 SentenceTransformers）。

    面向本地 ``BAAI/bge-m3`` 等模型目录：
      - 首次调用 ``embed_texts`` 时延迟加载，不拖慢应用启动与热重载；
      - 优先读取 ``<model_path>/onnx/model.onnx``（轻量、离线、无需 2GB PyTorch）；
      - 按 BGE-M3 官方约定执行 CLS Pooling + L2 归一化，输出 1024 维单位向量。
    """

    def __init__(
        self,
        *,
        model_path: str,
        dimension: int = 1024,
        max_length: int = 512,
    ) -> None:
        cleaned = (model_path or "").strip()
        if not cleaned:
            raise ValueError("embedding_model_path 不能为空")
        path = Path(cleaned)
        if not path.exists() or not path.is_dir():
            raise ValueError(f"本地 Embedding 模型目录不存在：{path}")
        self._model_path = path
        self._dimension = dimension
        self._max_length = max(16, int(max_length))
        self._lock = threading.Lock()
        self._mode: str | None = None
        self._ort_session: Any = None
        self._tokenizer: Any = None
        self._st_model: Any = None

    @property
    def dimension(self) -> int:
        return self._dimension

    def _resolve_onnx_files(self) -> tuple[Path, Path] | None:
        candidates = [
            (
                self._model_path / "onnx" / "model.onnx",
                self._model_path / "onnx" / "tokenizer.json",
            ),
            (self._model_path / "onnx" / "model.onnx", self._model_path / "tokenizer.json"),
            (self._model_path / "model.onnx", self._model_path / "tokenizer.json"),
        ]
        for model_file, tok_file in candidates:
            if model_file.is_file() and tok_file.is_file():
                return model_file, tok_file
        return None

    def _ensure_loaded(self) -> None:
        if self._mode is not None:
            return
        with self._lock:
            if self._mode is not None:
                return
            onnx_pair = self._resolve_onnx_files()
            if onnx_pair is not None:
                try:
                    import onnxruntime as ort
                    from tokenizers import Tokenizer
                except ModuleNotFoundError as exc:
                    raise RuntimeError(
                        "使用本地 ONNX Embedding 需安装可选依赖："
                        "pip install -e '.[local-embedding]'"
                    ) from exc
                model_file, tok_file = onnx_pair
                tokenizer = Tokenizer.from_file(str(tok_file))
                tokenizer.enable_truncation(max_length=self._max_length)
                tokenizer.enable_padding(pad_id=1, pad_token="<pad>")
                providers = (
                    ["CUDAExecutionProvider", "CPUExecutionProvider"]
                    if "CUDAExecutionProvider" in ort.get_available_providers()
                    else ["CPUExecutionProvider"]
                )
                self._ort_session = ort.InferenceSession(str(model_file), providers=providers)
                self._tokenizer = tokenizer
                self._mode = "onnx"
                return

            try:
                from sentence_transformers import SentenceTransformer
            except ModuleNotFoundError as exc:
                raise RuntimeError(
                    "模型目录未找到 onnx/model.onnx，且未安装 sentence-transformers"
                ) from exc
            self._st_model = SentenceTransformer(str(self._model_path))
            self._mode = "st"

    def embed_texts(self, texts: Sequence[str]) -> list[list[float]]:
        batch = [str(t) for t in texts]
        if not batch:
            return []
        self._ensure_loaded()

        if self._mode == "onnx":
            import numpy as np

            encodings = self._tokenizer.encode_batch(batch)
            input_ids = np.array([e.ids for e in encodings], dtype=np.int64)
            attention_mask = np.array([e.attention_mask for e in encodings], dtype=np.int64)

            input_names = {inp.name for inp in self._ort_session.get_inputs()}
            feeds: dict[str, Any] = {
                "input_ids": input_ids,
                "attention_mask": attention_mask,
            }
            if "token_type_ids" in input_names:
                feeds["token_type_ids"] = np.zeros_like(input_ids, dtype=np.int64)

            outputs = self._ort_session.run(None, feeds)
            # BGE-M3 dense 输出：last_hidden_state[:, 0, :] (CLS pooling) 或直接 [batch, dim]
            first = outputs[0]
            pooled = first[:, 0, :] if first.ndim == 3 else first
            norms = np.linalg.norm(pooled, axis=1, keepdims=True)
            norms = np.where(norms == 0, 1.0, norms)
            normalized = pooled / norms
            vectors = normalized.astype(float).tolist()
        else:
            raw = self._st_model.encode(batch, normalize_embeddings=True)
            vectors = [list(map(float, row)) for row in raw]

        if self._dimension and vectors and len(vectors[0]) != self._dimension:
            raise RuntimeError(
                f"本地 Embedding 维度不匹配：期望 {self._dimension}，实际 {len(vectors[0])}"
            )
        return vectors


def build_embedding_client() -> EmbeddingClient:
    """按应用配置装配 Embedding 客户端。"""
    if settings.embedding_backend == "local":
        return LocalEmbeddingClient(
            model_path=settings.embedding_model_path,
            dimension=settings.embedding_dim,
            max_length=settings.embedding_max_length,
        )
    if settings.embedding_backend == "openai_compat":
        return OpenAICompatibleEmbeddingClient(
            base_url=settings.embedding_base_url,
            model=settings.embedding_model,
            dimension=settings.embedding_dim,
            api_key=settings.embedding_api_key,
            timeout=settings.semantic_timeout_seconds,
        )
    return FakeEmbeddingClient(dimension=min(settings.embedding_dim, 64))
