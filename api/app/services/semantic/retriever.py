"""四信号字段映射候选检索引擎（带熔断与平滑降级）。

四路信号分工：
  1. 确定性预匹配（同名 + 类型兼容 + 敏感度一致）直接锁定强先验；
  2. 词法归一化相似度（下划线/驼峰/词根）；
  3. 向量语义召回（Qdrant / InMemory 多 Facet 匹配别名与业务描述）；
  4. 安全值域重合度（ES / InMemory 仅 L1/L2 枚举值，专治无语义暗码列）；
  5. 叠加 ``field_mapping.py`` 确定性类型校验，预推白名单转换（如 ``cast_date``）。
"""

import logging
import re
import time
from typing import Any

from app.services.field_mapping import (
    NormalizedFieldMapping,
    check_mapping_type_compatibility,
    parse_transform,
)
from app.services.semantic.embedding import EmbeddingClient
from app.services.semantic.models import (
    ConfidenceTier,
    MappingCandidate,
    MappingCandidateMatrix,
    MetadataScope,
    SourceColumnCandidates,
    UnifiedColumnDoc,
)
from app.services.semantic.stores import ColumnSemanticStore, ValueCatalogStore

logger = logging.getLogger(__name__)

_TOKEN_SPLIT = re.compile(r"[_\-\s]+|(?<=[a-z])(?=[A-Z])")


def _lexical_similarity(left: str, right: str) -> float:
    l_norm = left.strip().lower()
    r_norm = right.strip().lower()
    if not l_norm or not r_norm:
        return 0.0
    if l_norm == r_norm:
        return 1.0
    l_tokens = {t for t in _TOKEN_SPLIT.split(l_norm) if t}
    r_tokens = {t for t in _TOKEN_SPLIT.split(r_norm) if t}
    if not l_tokens or not r_tokens:
        return 0.0
    inter = len(l_tokens & r_tokens)
    union = len(l_tokens | r_tokens)
    return inter / union if union else 0.0


def _recommend_transform(source_type: str, target_type: str) -> tuple[bool, str | None]:
    """用确定性规则检查是否直接兼容；不兼容时探测受控白名单转换。"""
    direct = NormalizedFieldMapping("s", "t", raw_transform=None, transform=None)
    if check_mapping_type_compatibility(direct, source_type, target_type) is None:
        return True, None

    tgt_upper = (target_type or "").upper()
    candidates: list[str] = []
    if "DATE" in tgt_upper and "TIME" not in tgt_upper:
        candidates.append("cast_date")
    elif "TIME" in tgt_upper:
        candidates.append("cast_timestamp")
    elif "DECIMAL" in tgt_upper or "NUMERIC" in tgt_upper:
        candidates.append("cast_decimal(18,2)")
    elif "BIGINT" in tgt_upper:
        candidates.append("cast_bigint")
    elif "INT" in tgt_upper:
        candidates.append("cast_int")
    elif "DOUBLE" in tgt_upper or "FLOAT" in tgt_upper:
        candidates.append("cast_double")
    elif "BOOL" in tgt_upper:
        candidates.append("cast_boolean")
    elif "CHAR" in tgt_upper or "TEXT" in tgt_upper or "STRING" in tgt_upper:
        candidates.append("cast_string")

    for tx in candidates:
        spec, err = parse_transform(tx)
        if err is None and spec is not None:
            m = NormalizedFieldMapping("s", "t", raw_transform=tx, transform=spec)
            if check_mapping_type_compatibility(m, source_type, target_type) is None:
                return True, spec.canonical
    return False, None


def _tier(score: float) -> ConfidenceTier:
    if score >= 0.78:
        return "high"
    if score >= 0.45:
        return "medium"
    return "low"


class MappingCandidateRetriever:
    """面向源→目标表字段对齐的多信号检索器（含轻量熔断降级）。"""

    def __init__(
        self,
        *,
        embedding: EmbeddingClient | None = None,
        column_store: ColumnSemanticStore | None = None,
        value_store: ValueCatalogStore | None = None,
        failure_threshold: int = 3,
        cooldown_seconds: float = 60.0,
    ) -> None:
        self._embedding = embedding
        self._column_store = column_store
        self._value_store = value_store
        self._failure_threshold = failure_threshold
        self._cooldown_seconds = cooldown_seconds
        self._consecutive_failures = 0
        self._circuit_open_until = 0.0

    def _circuit_is_open(self) -> bool:
        return time.monotonic() < self._circuit_open_until

    def _record_failure(self, reason: str) -> None:
        self._consecutive_failures += 1
        if self._consecutive_failures >= self._failure_threshold:
            self._circuit_open_until = time.monotonic() + self._cooldown_seconds
            logger.warning(
                "语义检索熔断器已打开（冷却 %.0fs）：%s", self._cooldown_seconds, reason
            )

    def _record_success(self) -> None:
        self._consecutive_failures = 0

    def retrieve(
        self,
        *,
        source_docs: list[UnifiedColumnDoc],
        target_docs: list[UnifiedColumnDoc],
        target_scope: MetadataScope,
        source_table: str,
        target_table: str,
        top_k: int = 3,
    ) -> MappingCandidateMatrix:
        """为源表每一列计算 Top-K 目标列候选与证据；外部依赖故障时平滑降级。"""
        target_by_name = {d.column_name: d for d in target_docs}
        degraded = False
        degraded_reason: str | None = None

        # 1) 先筛出未直接同名锁定的异构列，仅对异构列批量向量化（控延迟与成本）
        heterogeneous: list[UnifiedColumnDoc] = []
        exact_results: dict[str, SourceColumnCandidates] = {}

        for src in source_docs:
            same = target_by_name.get(src.column_name)
            if same is not None:
                compat, tx = _recommend_transform(src.physical_type, same.physical_type)
                sens_ok = src.sensitivity_level == same.sensitivity_level
                if compat and tx is None and sens_ok:
                    exact_results[src.column_name] = SourceColumnCandidates(
                        source_field=src.column_name,
                        source_type=src.physical_type,
                        source_sensitivity=src.sensitivity_level,
                        exact_locked=True,
                        candidates=[
                            MappingCandidate(
                                target_field=same.column_name,
                                target_type=same.physical_type,
                                target_sensitivity=same.sensitivity_level,
                                score=1.0,
                                confidence_tier="high",
                                recommended_transform=None,
                                type_compatible=True,
                                sensitivity_aligned=True,
                                evidence=["同名且类型与敏感分级完全兼容"],
                            )
                        ],
                    )
                    continue
            heterogeneous.append(src)

        # 2) 对异构列执行批量向量召回（受熔断器保护）
        vec_hits_by_src: dict[str, dict[str, Any]] = {}
        if heterogeneous and self._embedding and self._column_store:
            if self._circuit_is_open():
                degraded = True
                degraded_reason = "语义检索处于熔断冷却期，已自动降级"
            else:
                try:
                    queries = [
                        " ".join(
                            part
                            for part in (
                                src.column_name,
                                src.description,
                                " ".join(src.aliases),
                            )
                            if part
                        )
                        for src in heterogeneous
                    ]
                    vectors = self._embedding.embed_texts(queries)
                    for src, vec in zip(heterogeneous, vectors, strict=True):
                        hits = self._column_store.search_columns(
                            scope=target_scope,
                            query_vector=vec,
                            table_name=target_table,
                            top_k=max(top_k, 5),
                        )
                        vec_hits_by_src[src.column_name] = {
                            h.doc.column_name: h for h in hits
                        }
                    self._record_success()
                except Exception as exc:  # noqa: BLE001 —— 外部依赖异常必须平滑降级
                    degraded = True
                    degraded_reason = f"向量语义检索不可用（{exc.__class__.__name__}），已降级"
                    self._record_failure(degraded_reason)

        # 3) 对 L1/L2 带安全枚举值的异构列执行值域重合召回
        val_hits_by_src: dict[str, dict[str, Any]] = {}
        if heterogeneous and self._value_store and not self._circuit_is_open():
            try:
                for src in heterogeneous:
                    if src.sensitivity_level in ("L3", "L4") or not src.safe_enum_values:
                        continue
                    v_hits = self._value_store.search_by_values(
                        scope=target_scope,
                        values=src.safe_enum_values,
                        table_name=target_table,
                        top_k=max(top_k, 5),
                    )
                    val_hits_by_src[src.column_name] = {h.column_name: h for h in v_hits}
            except Exception as exc:  # noqa: BLE001
                degraded = True
                degraded_reason = f"枚举值域检索不可用（{exc.__class__.__name__}），已降级"
                self._record_failure(degraded_reason)

        # 4) 融合四信号打分并组装候选矩阵
        ordered: list[SourceColumnCandidates] = []
        for src in source_docs:
            if src.column_name in exact_results:
                ordered.append(exact_results[src.column_name])
                continue

            vec_map = vec_hits_by_src.get(src.column_name, {})
            val_map = val_hits_by_src.get(src.column_name, {})
            scored: list[MappingCandidate] = []

            for tgt in target_docs:
                lex = _lexical_similarity(src.column_name, tgt.column_name)
                vh = vec_map.get(tgt.column_name)
                eh = val_map.get(tgt.column_name)
                vec_score = vh.score if vh is not None else 0.0
                val_score = eh.overlap_ratio if eh is not None else 0.0

                if lex < 0.25 and vec_score < 0.25 and val_score < 0.25:
                    continue

                compat, tx = _recommend_transform(src.physical_type, tgt.physical_type)
                sens_ok = src.sensitivity_level == tgt.sensitivity_level

                # 融合打分：值域重合与语义向量为强信号，词法为辅，类型不兼容扣分
                raw_score = max(
                    0.55 * vec_score + 0.30 * lex + 0.15 * (1.0 if compat else 0.0),
                    0.70 * val_score + 0.20 * vec_score + 0.10 * (1.0 if compat else 0.0),
                )
                if not compat:
                    raw_score *= 0.65
                final_score = round(min(1.0, max(0.0, raw_score)), 4)

                evidence: list[str] = []
                if lex >= 0.35:
                    evidence.append(f"列名词法相似({lex:.2f})")
                if vh is not None:
                    evidence.append(
                        f"向量命中[{vh.matched_facet}:'{vh.matched_text}']({vec_score:.2f})"
                    )
                if eh is not None:
                    sample_str = ",".join(eh.matched_values[:3])
                    evidence.append(f"枚举值域重合{int(val_score * 100)}%({sample_str})")
                if tx is not None:
                    evidence.append(f"需受控转换 {tx}")
                if not sens_ok:
                    evidence.append(
                        f"敏感级别差异({src.sensitivity_level}->{tgt.sensitivity_level})"
                    )

                scored.append(
                    MappingCandidate(
                        target_field=tgt.column_name,
                        target_type=tgt.physical_type,
                        target_sensitivity=tgt.sensitivity_level,
                        score=final_score,
                        confidence_tier=_tier(final_score),
                        recommended_transform=tx,
                        type_compatible=compat,
                        sensitivity_aligned=sens_ok,
                        evidence=evidence,
                    )
                )

            scored.sort(key=lambda c: c.score, reverse=True)
            ordered.append(
                SourceColumnCandidates(
                    source_field=src.column_name,
                    source_type=src.physical_type,
                    source_sensitivity=src.sensitivity_level,
                    exact_locked=False,
                    candidates=scored[:top_k],
                )
            )

        return MappingCandidateMatrix(
            source_table=source_table,
            target_table=target_table,
            degraded=degraded,
            degraded_reason=degraded_reason,
            columns=ordered,
        )
