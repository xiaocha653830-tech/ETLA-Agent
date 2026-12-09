"""字段映射规范化、转换白名单校验与类型兼容性判定。

本模块是 Plan.field_mappings 到 SeaTunnel Transform 配置渲染与门禁校验的共享核心：
  1. **安全标识符校验**：源/目标字段名必须为合法列标识符，阻断 SQL / HOCON 注入；
  2. **受控转换白名单**：只允许 SeaTunnel 2.3.13 ``Sql`` Transform 确定性支持的标准转换，
     未知或任意表达式一律拒绝，绝不直接拼接；
  3. **类型兼容性校验**：结合源列类型、转换目标类型与目标列类型做确定性判定，
     无法识别的类型不静默放行。
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any

# 仅允许字母/下划线开头的常规列标识符，杜绝引号、分号、空格、注释等注入字符。
_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

# 支持带精度参数的 cast_decimal(p, s)
_DECIMAL_TRANSFORM_RE = re.compile(
    r"^(?:cast_decimal|decimal|to_decimal|cast\s*\(\s*decimal)\s*(?:\(\s*(\d+)\s*,\s*(\d+)\s*\))?\)?$",
    re.IGNORECASE,
)

# SQL 列类型字符串归一化（取括号前的基类型名）
_SQL_TYPE_BASE_RE = re.compile(r"^\s*([A-Za-z][A-Za-z0-9_ ]*?)\s*(?:\([^)]*\))?\s*$")


@dataclass(frozen=True)
class TransformSpec:
    """规范化后的受控字段转换规格。"""

    canonical: str
    sql_template: str  # 使用 {field} 占位符
    output_family: str
    allowed_source_families: frozenset[str] | None = None


@dataclass(frozen=True)
class NormalizedFieldMapping:
    """经过校验与规范化的单条字段映射。"""

    source_field: str
    target_field: str
    transform: TransformSpec | None
    raw_transform: str | None
    sensitivity_level: str | None = None

    @property
    def is_rename(self) -> bool:
        return self.source_field != self.target_field

    @property
    def has_transform(self) -> bool:
        return self.transform is not None

    def to_sql_select_item(self) -> str:
        """渲染为 SeaTunnel Sql Transform 的单列 SELECT 表达式。"""
        if self.transform is None:
            if self.source_field == self.target_field:
                return self.source_field
            return f"{self.source_field} AS {self.target_field}"
        expr = self.transform.sql_template.format(field=self.source_field)
        return f"{expr} AS {self.target_field}"


# 无需表达式转换的显式标记
_NOOP_TRANSFORMS = frozenset({"direct", "identity", "none", "rename", "passthrough"})

_ALL_NUMERIC = frozenset({"integer", "float", "decimal"})
_STRING_OR_NUMERIC = frozenset({"string", "integer", "float", "decimal"})
_STRING_OR_TEMPORAL = frozenset({"string", "date", "timestamp"})

_STATIC_TRANSFORMS: dict[str, TransformSpec] = {
    "cast_int": TransformSpec(
        canonical="cast_int",
        sql_template="CAST({field} AS INT)",
        output_family="integer",
        allowed_source_families=frozenset({"integer", "float", "decimal", "string", "boolean"}),
    ),
    "cast_bigint": TransformSpec(
        canonical="cast_bigint",
        sql_template="CAST({field} AS BIGINT)",
        output_family="integer",
        allowed_source_families=frozenset({"integer", "float", "decimal", "string", "boolean"}),
    ),
    "cast_double": TransformSpec(
        canonical="cast_double",
        sql_template="CAST({field} AS DOUBLE)",
        output_family="float",
        allowed_source_families=_STRING_OR_NUMERIC,
    ),
    "cast_string": TransformSpec(
        canonical="cast_string",
        sql_template="CAST({field} AS STRING)",
        output_family="string",
        allowed_source_families=frozenset(
            {"string", "integer", "float", "decimal", "boolean", "date", "timestamp"}
        ),
    ),
    "cast_boolean": TransformSpec(
        canonical="cast_boolean",
        sql_template="CAST({field} AS BOOLEAN)",
        output_family="boolean",
        allowed_source_families=frozenset({"boolean", "integer", "string"}),
    ),
    "cast_date": TransformSpec(
        canonical="cast_date",
        sql_template="CAST({field} AS DATE)",
        output_family="date",
        allowed_source_families=_STRING_OR_TEMPORAL,
    ),
    "cast_timestamp": TransformSpec(
        canonical="cast_timestamp",
        sql_template="CAST({field} AS TIMESTAMP)",
        output_family="timestamp",
        allowed_source_families=_STRING_OR_TEMPORAL,
    ),
    "trim": TransformSpec(
        canonical="trim",
        sql_template="TRIM({field})",
        output_family="string",
        allowed_source_families=frozenset({"string"}),
    ),
    "upper": TransformSpec(
        canonical="upper",
        sql_template="UPPER({field})",
        output_family="string",
        allowed_source_families=frozenset({"string"}),
    ),
    "lower": TransformSpec(
        canonical="lower",
        sql_template="LOWER({field})",
        output_family="string",
        allowed_source_families=frozenset({"string"}),
    ),
}

_TRANSFORM_ALIASES: dict[str, str] = {
    "int": "cast_int",
    "to_int": "cast_int",
    "cast(int)": "cast_int",
    "bigint": "cast_bigint",
    "long": "cast_bigint",
    "to_bigint": "cast_bigint",
    "cast(bigint)": "cast_bigint",
    "double": "cast_double",
    "float": "cast_double",
    "to_double": "cast_double",
    "cast(double)": "cast_double",
    "string": "cast_string",
    "str": "cast_string",
    "varchar": "cast_string",
    "to_string": "cast_string",
    "cast(string)": "cast_string",
    "boolean": "cast_boolean",
    "bool": "cast_boolean",
    "to_boolean": "cast_boolean",
    "cast(boolean)": "cast_boolean",
    "date": "cast_date",
    "to_date": "cast_date",
    "cast(date)": "cast_date",
    "timestamp": "cast_timestamp",
    "datetime": "cast_timestamp",
    "to_timestamp": "cast_timestamp",
    "cast(timestamp)": "cast_timestamp",
}

SUPPORTED_TRANSFORMS: tuple[str, ...] = (
    "cast_int",
    "cast_bigint",
    "cast_double",
    "cast_decimal(p,s)",
    "cast_string",
    "cast_boolean",
    "cast_date",
    "cast_timestamp",
    "trim",
    "upper",
    "lower",
)


def is_valid_field_identifier(name: str) -> bool:
    """检查字段名是否为安全列标识符。"""
    return bool(name) and bool(_IDENTIFIER_RE.match(name))


def parse_transform(raw: Any) -> tuple[TransformSpec | None, str | None]:
    """解析并校验受控字段转换。

    返回 ``(TransformSpec | None, error_message | None)``：
    - 无转换（``None`` / 空串 / ``direct`` 等）→ ``(None, None)``
    - 命中白名单 → ``(TransformSpec, None)``
    - 不在白名单或参数非法 → ``(None, 具体错误原因)``
    """
    if raw is None:
        return None, None
    if not isinstance(raw, str):
        return None, f"转换类型必须为字符串，实际为 {type(raw).__name__}"

    text = raw.strip()
    if not text:
        return None, None

    lowered = text.lower()
    if lowered in _NOOP_TRANSFORMS:
        return None, None

    canonical = _TRANSFORM_ALIASES.get(lowered, lowered)
    if canonical in _STATIC_TRANSFORMS:
        return _STATIC_TRANSFORMS[canonical], None

    decimal_match = _DECIMAL_TRANSFORM_RE.match(text)
    if decimal_match:
        p_raw, s_raw = decimal_match.group(1), decimal_match.group(2)
        if p_raw is None and s_raw is None:
            precision, scale = 18, 2
        else:
            precision, scale = int(p_raw), int(s_raw)
            if not (1 <= precision <= 38 and 0 <= scale <= precision):
                return (
                    None,
                    (
                        f"转换 {text!r} 的 DECIMAL 精度参数非法"
                        "（要求 1<=precision<=38 且 0<=scale<=precision）"
                    ),
                )
        return (
            TransformSpec(
                canonical=f"cast_decimal({precision},{scale})",
                sql_template=f"CAST({{field}} AS DECIMAL({precision}, {scale}))",
                output_family="decimal",
                allowed_source_families=_STRING_OR_NUMERIC,
            ),
            None,
        )

    return (
        None,
        f"暂不支持的字段转换 {text!r}（当前仅支持：{', '.join(SUPPORTED_TRANSFORMS)}）",
    )


def validate_field_mappings(
    raw_mappings: Any,
) -> tuple[list[NormalizedFieldMapping], list[str]]:
    """校验并规范化整个 ``field_mappings`` 列表，同时保留原始顺序。

    检查：
    - 源/目标字段名非空且为安全列标识符；
    - 映射项是否重复；
    - 同一目标字段是否被多个源字段冲突写入；
    - 转换表达式是否命中受控白名单。
    """
    if raw_mappings is None:
        return [], []
    if not isinstance(raw_mappings, list):
        return [], ["field_mappings 必须是列表"]

    normalized: list[NormalizedFieldMapping] = []
    problems: list[str] = []
    seen_pairs: set[tuple[str, str]] = set()
    target_sources: dict[str, str] = {}

    for index, item in enumerate(raw_mappings, start=1):
        if not isinstance(item, dict):
            problems.append(f"第 {index} 条字段映射格式无效（必须为对象）")
            continue

        source_field = str(item.get("source_field") or "").strip()
        target_field = str(item.get("target_field") or "").strip()
        raw_transform = item.get("transform")
        sensitivity = item.get("sensitivity_level")

        if not source_field:
            problems.append(f"第 {index} 条字段映射缺少 source_field")
            continue
        if not target_field:
            problems.append(f"第 {index} 条字段映射（源字段 {source_field}）缺少 target_field")
            continue

        if not is_valid_field_identifier(source_field):
            problems.append(f"源字段名 {source_field!r} 含有非法字符，无法安全用于配置渲染")
            continue
        if not is_valid_field_identifier(target_field):
            problems.append(f"目标字段名 {target_field!r} 含有非法字符，无法安全用于配置渲染")
            continue

        pair = (source_field, target_field)
        if pair in seen_pairs:
            problems.append(f"字段映射重复：{source_field} -> {target_field}")
            continue
        seen_pairs.add(pair)

        if target_field in target_sources:
            prev = target_sources[target_field]
            problems.append(
                f"目标字段 {target_field} 存在写入冲突："
                f"源字段 {prev} 与 {source_field} 同时映射到该字段"
            )
            continue
        target_sources[target_field] = source_field

        spec, err = parse_transform(raw_transform)
        if err is not None:
            problems.append(f"字段 {source_field} -> {target_field}：{err}")
            continue

        cleaned_raw = (
            raw_transform.strip()
            if isinstance(raw_transform, str) and raw_transform.strip()
            else None
        )
        normalized.append(
            NormalizedFieldMapping(
                source_field=source_field,
                target_field=target_field,
                transform=spec,
                raw_transform=cleaned_raw,
                sensitivity_level=str(sensitivity) if isinstance(sensitivity, str) else None,
            )
        )

    return normalized, problems


# --------------------------------------------------------------------------
# SQL 类型族归一与兼容性判定（供确定性门禁使用）
# --------------------------------------------------------------------------

_TYPE_FAMILY_MAP: dict[str, str] = {
    # integer
    "tinyint": "integer",
    "smallint": "integer",
    "mediumint": "integer",
    "int": "integer",
    "integer": "integer",
    "bigint": "integer",
    "largeint": "integer",
    "int2": "integer",
    "int4": "integer",
    "int8": "integer",
    "serial": "integer",
    "bigserial": "integer",
    # float
    "float": "float",
    "double": "float",
    "real": "float",
    "double precision": "float",
    "float4": "float",
    "float8": "float",
    # decimal
    "decimal": "decimal",
    "numeric": "decimal",
    "dec": "decimal",
    "decimalv2": "decimal",
    "decimalv3": "decimal",
    # string
    "char": "string",
    "varchar": "string",
    "string": "string",
    "text": "string",
    "tinytext": "string",
    "mediumtext": "string",
    "longtext": "string",
    "character varying": "string",
    "character": "string",
    "json": "string",
    "jsonb": "string",
    "uuid": "string",
    # boolean
    "bool": "boolean",
    "boolean": "boolean",
    "bit": "boolean",
    # date
    "date": "date",
    "datev2": "date",
    # timestamp
    "datetime": "timestamp",
    "datetimev2": "timestamp",
    "timestamp": "timestamp",
    "timestamp without time zone": "timestamp",
    "timestamp with time zone": "timestamp",
    "timestamptz": "timestamp",
}

# 允许隐式兼容的 (源/输出类型族 -> 目标类型族) 集合
_COMPATIBLE_FAMILIES: dict[str, frozenset[str]] = {
    "integer": frozenset({"integer", "decimal", "float", "string"}),
    "float": frozenset({"float", "decimal", "string"}),
    "decimal": frozenset({"decimal", "float", "string"}),
    "string": frozenset({"string"}),
    "boolean": frozenset({"boolean", "integer", "string"}),
    "date": frozenset({"date", "timestamp", "string"}),
    "timestamp": frozenset({"timestamp", "date", "string"}),
}


def classify_sql_type(raw_type: Any) -> str | None:
    """将数据库列类型字符串归类到标准类型族。

    - 未提供类型信息（``None`` 或空串）→ ``None``
    - 提供类型信息但不在已知集合内 → ``"unknown"``（调用方不得静默放行）
    """
    if raw_type is None:
        return None
    text = str(raw_type).strip()
    if not text:
        return None
    # 去掉 unsigned 等尾部修饰词
    cleaned = re.sub(r"\bunsigned\b", "", text, flags=re.IGNORECASE).strip()
    match = _SQL_TYPE_BASE_RE.match(cleaned)
    if not match:
        return "unknown"
    base = " ".join(match.group(1).lower().split())
    return _TYPE_FAMILY_MAP.get(base, "unknown")


def check_mapping_type_compatibility(
    mapping: NormalizedFieldMapping,
    source_type: Any,
    target_type: Any,
) -> str | None:
    """校验单条映射的源/目标类型兼容性。返回 ``None`` 表示兼容，否则返回具体原因。"""
    src_family = classify_sql_type(source_type)
    tgt_family = classify_sql_type(target_type)

    # 任一侧未采集到类型元数据时不伪造结论，交给外层逻辑决定；
    # 但一旦存在无法识别的类型名，绝不静默判定为通过。
    if src_family == "unknown":
        return (
            f"字段 {mapping.source_field} -> {mapping.target_field}："
            f"无法识别源字段类型 {source_type!r}，不能确认类型兼容性"
        )
    if tgt_family == "unknown":
        return (
            f"字段 {mapping.source_field} -> {mapping.target_field}："
            f"无法识别目标字段类型 {target_type!r}，不能确认类型兼容性"
        )

    if mapping.transform is not None:
        if (
            src_family is not None
            and mapping.transform.allowed_source_families is not None
            and src_family not in mapping.transform.allowed_source_families
        ):
            return (
                f"字段 {mapping.source_field} -> {mapping.target_field}："
                f"源类型 {source_type} 不支持转换 {mapping.transform.canonical}"
            )
        effective_family = mapping.transform.output_family
    else:
        effective_family = src_family

    if effective_family is None or tgt_family is None:
        return None

    allowed_targets = _COMPATIBLE_FAMILIES.get(effective_family, frozenset())
    if tgt_family not in allowed_targets:
        via = f"（经 {mapping.transform.canonical} 转换后）" if mapping.transform else ""
        return (
            f"字段 {mapping.source_field} -> {mapping.target_field}："
            f"源类型 {source_type}{via}与目标类型 {target_type} 不兼容"
        )
    return None
