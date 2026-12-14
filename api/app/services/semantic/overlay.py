"""物理真值与语义 Overlay 合并器（含 PII 硬拦截）。

核心原则：
  - 动态 ``MetadataProfile``（``schema_json["tables"]``）是唯一物理真值；
  - Overlay 中若出现物理库已不存在的表或列，记录为 ``orphaned`` 并跳过，绝不造幽灵字段；
  - L3 / L4 敏感列禁止保留任何值域样例；L1 / L2 枚举值入库前二次过 ``assess_column`` 复核。
"""

from dataclasses import dataclass
from typing import Any

from app.services.semantic.models import (
    ColumnOverlay,
    MetadataScope,
    SemanticOverlay,
    TableOverlay,
    UnifiedColumnDoc,
)
from app.services.sensitivity import SensitivityLevel, assess_column

# 安全枚举值上限：防止高基数列（流水号、长文本）污染 ES 索引
MAX_SAFE_ENUM_VALUES = 200
MAX_ENUM_VALUE_LENGTH = 64

_FORBIDDEN_LEVELS = frozenset({"L3", "L4"})


@dataclass(frozen=True)
class MergeReport:
    docs: list[UnifiedColumnDoc]
    orphaned_tables: list[str]
    orphaned_columns: list[str]
    pii_blocked_columns: list[str]


def parse_yaml_overlay(raw_yaml: str) -> SemanticOverlay:
    """解析兼容 Data-Agent ``meta_config.yaml`` 结构的语义词典。"""
    import yaml

    data = yaml.safe_load(raw_yaml) or {}
    if not isinstance(data, dict):
        raise ValueError("语义词典 YAML 顶层必须是对象")
    return SemanticOverlay.model_validate(data)


def _filter_safe_enum_values(
    *,
    column_name: str,
    sensitivity_level: str,
    raw_values: list[str] | None,
    sync_requested: bool,
) -> tuple[list[str], bool]:
    """返回 ``(safe_values, pii_blocked)``。"""
    if not raw_values or not sync_requested:
        return [], False

    # 第一道硬拦截：物理分级已定为 L3 / L4，绝对禁止入值域索引
    if sensitivity_level in _FORBIDDEN_LEVELS:
        return [], True

    cleaned = sorted(
        {
            str(v).strip()
            for v in raw_values
            if v is not None and 0 < len(str(v).strip()) <= MAX_ENUM_VALUE_LENGTH
        }
    )
    if not cleaned or len(cleaned) > MAX_SAFE_ENUM_VALUES:
        return [], False

    # 第二道硬拦截：仅对候选值域本身再跑一次敏感识别，防止命名无规律列混入手机号/身份证/邮箱
    # （不重复按列名匹配，避免 region_name / product_name 等已定为 L2 的维度列被 name 关键词误伤）
    recheck = assess_column("", cleaned[:20])
    if recheck.level in (SensitivityLevel.L3, SensitivityLevel.L4):
        return [], True

    return cleaned, False


def extract_safe_enum_candidates_from_tables(
    tables: list[dict[str, Any]],
) -> dict[str, list[str]]:
    """从 MetadataProfile 的 schema_json['tables'] 中仅提取 L1/L2 列的安全样本值。

    L3 / L4 敏感列在此阶段即直接跳过，绝不进入后续值域候选。
    """
    candidates: dict[str, list[str]] = {}
    for table in tables:
        table_name = str(table.get("name") or "").strip()
        if not table_name:
            continue
        for col in table.get("columns") or []:
            col_name = str(col.get("name") or "").strip()
            level = str(col.get("level") or "L2")
            if not col_name or level in _FORBIDDEN_LEVELS:
                continue
            samples = [
                str(v).strip()
                for v in (col.get("samples") or [])
                if v is not None and str(v).strip()
            ]
            if samples:
                candidates[f"{table_name}.{col_name}"] = samples
    return candidates


def merge_profile_with_overlay(
    *,
    scope: MetadataScope,
    tables: list[dict[str, Any]],
    overlay: SemanticOverlay | None = None,
    raw_enum_by_column: dict[str, list[str]] | None = None,
    auto_sync_safe_enums: bool = False,
) -> MergeReport:
    """将 ``MetadataProfile.schema_json["tables"]`` 与可选 ``SemanticOverlay`` 合并。

    :param raw_enum_by_column: 可选的 ``{"table.column": [distinct_values]}`` 安全枚举候选
    :param auto_sync_safe_enums: 为 True 时，即使未显式配置 YAML overlay.sync，
        也自动对 L1/L2 列传入的安全样本值做二次 PII 复核并写入 safe_enum_values
    """
    overlay_tables: dict[str, TableOverlay] = {}
    if overlay is not None:
        overlay_tables = {t.name: t for t in overlay.tables}

    physical_table_names: set[str] = set()
    docs: list[UnifiedColumnDoc] = []
    orphaned_columns: list[str] = []
    pii_blocked_columns: list[str] = []
    enum_source = dict(raw_enum_by_column or {})
    if auto_sync_safe_enums:
        for k, vals in extract_safe_enum_candidates_from_tables(tables).items():
            enum_source.setdefault(k, vals)

    for table in tables:
        table_name = str(table.get("name") or "").strip()
        if not table_name:
            continue
        physical_table_names.add(table_name)
        t_overlay = overlay_tables.get(table_name)
        col_overlays: dict[str, ColumnOverlay] = (
            {c.name: c for c in t_overlay.columns} if t_overlay else {}
        )
        physical_cols: set[str] = set()

        for col in table.get("columns") or []:
            col_name = str(col.get("name") or "").strip()
            if not col_name:
                continue
            physical_cols.add(col_name)
            c_overlay = col_overlays.get(col_name)

            level = str(col.get("level") or "L2")
            if level not in ("L1", "L2", "L3", "L4"):
                level = "L2"

            db_comment = str(col.get("comment") or "").strip()
            description = (
                c_overlay.description.strip()
                if c_overlay and c_overlay.description.strip()
                else db_comment
            )
            aliases = list(dict.fromkeys(c_overlay.alias)) if c_overlay else []
            role = c_overlay.role if c_overlay else None
            sync_requested = (
                bool(c_overlay.sync) if c_overlay is not None else auto_sync_safe_enums
            )
            if auto_sync_safe_enums and c_overlay is not None and not c_overlay.sync:
                sync_requested = True

            key = f"{table_name}.{col_name}"
            safe_enums, blocked = _filter_safe_enum_values(
                column_name=col_name,
                sensitivity_level=level,
                raw_values=enum_source.get(key),
                sync_requested=sync_requested,
            )
            if blocked:
                pii_blocked_columns.append(key)

            doc = UnifiedColumnDoc(
                scope=scope,
                table_name=table_name,
                column_name=col_name,
                physical_type=str(col.get("type") or ""),
                nullable=bool(col.get("nullable", True)),
                sensitivity_level=level,  # type: ignore[arg-type]
                sensitivity_category=col.get("category"),
                role=role,
                description=description,
                aliases=aliases,
                safe_enum_values=safe_enums,
            )
            doc = doc.model_copy(update={"content_hash": doc.compute_content_hash()})
            docs.append(doc)

        for ov_col_name in col_overlays:
            if ov_col_name not in physical_cols:
                orphaned_columns.append(f"{table_name}.{ov_col_name}")

    orphaned_tables = [
        name for name in overlay_tables if name not in physical_table_names
    ]
    return MergeReport(
        docs=docs,
        orphaned_tables=orphaned_tables,
        orphaned_columns=orphaned_columns,
        pii_blocked_columns=pii_blocked_columns,
    )
