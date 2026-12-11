"""Schema 探查、类型兼容、算子规格与数据库方言知识工具（Tier 1 只读）。

所有工具只读取 ``EndpointContext``、M4 注册表与静态方言知识库，不持有数据库凭据，
不返回任何未脱敏样本值，确保完全安全且可离线单测。
"""

from typing import Any, Literal

from pydantic import BaseModel, Field

from app.registry.catalog import get_operator
from app.services.agent_tools.registry import AgentToolRegistry, ReadOnlyToolSpec
from app.services.endpoint_context import EndpointContext
from app.services.field_mapping import (
    NormalizedFieldMapping,
    check_mapping_type_compatibility,
    parse_transform,
)

# --------------------------------------------------------------------------
# 工具入参 Schema（边界严格校验）
# --------------------------------------------------------------------------


class ListTablesArgs(BaseModel):
    side: Literal["source", "target"] = Field(description="探查源端(source)还是目标端(target)")
    keyword: str | None = Field(default=None, max_length=128, description="可选表名模糊关键词")
    limit: int = Field(default=30, ge=1, le=100, description="最多返回表数量")


class DescribeTableArgs(BaseModel):
    side: Literal["source", "target"] = Field(description="源端(source)还是目标端(target)")
    table_name: str = Field(min_length=1, max_length=128, description="精确表名")


class CheckTypeCompatibilityArgs(BaseModel):
    source_type: str = Field(min_length=1, max_length=64, description="源字段类型，如 VARCHAR(20)")
    target_type: str = Field(min_length=1, max_length=64, description="目标字段类型，如 DATE")
    transform: str | None = Field(
        default=None,
        max_length=128,
        description="拟采用的受控转换标识，如 cast_date / cast_decimal(10,2) / null",
    )


class LookupOperatorArgs(BaseModel):
    operator_id: str = Field(
        min_length=1,
        max_length=128,
        description="受管算子完整标识，如 seatunnel.sink.Doris",
    )


class QueryDialectSkillArgs(BaseModel):
    source_engine: str = Field(min_length=1, max_length=64, description="源引擎，如 mysql")
    target_engine: str = Field(min_length=1, max_length=64, description="目标引擎，如 doris")
    topic: str | None = Field(
        default=None,
        max_length=64,
        description="可选主题关键词：type / ddl / sink / cdc / encoding",
    )


# --------------------------------------------------------------------------
# 结构化方言知识库（可随实践持续扩充）
# --------------------------------------------------------------------------

_DIALECT_SKILLS: list[dict[str, Any]] = [
    {
        "engines": ("mysql", "doris"),
        "topic": "sink",
        "title": "SeaTunnel 2.3.13 Doris Sink 属性约束",
        "rules": [
            "禁止使用已废弃的 table.identifier，必须分开配置 database 与 table。",
            "sink.label-prefix 由渲染器按 run_id 自动注入，方案无需手写。",
            "doris.config 需使用 json + read_json_by_line=true（渲染器自动补齐）。",
        ],
    },
    {
        "engines": ("mysql", "doris"),
        "topic": "type",
        "title": "MySQL -> Doris 常见字段类型兼容规则",
        "rules": [
            (
                "字符串日期(VARCHAR)写入 Doris DATE/DATETIME 时"
                "必须显式使用 cast_date 或 cast_timestamp。"
            ),
            "字符串金额(VARCHAR)写入 Doris DECIMAL(p,s) 时必须显式使用 cast_decimal(p,s)。",
            "MySQL TINYINT(1) 映射到 Doris BOOLEAN 时建议使用 cast_boolean。",
            "目标表标记为 NOT NULL 且无默认值的列必须在 field_mappings 中显式映射。",
        ],
    },
    {
        "engines": ("postgresql", "doris"),
        "topic": "type",
        "title": "PostgreSQL -> Doris 常见字段类型兼容规则",
        "rules": [
            "PostgreSQL JDBC 驱动类名应为 org.postgresql.Driver。",
            (
                "NUMERIC/MONEY 等高精度数值写入 Doris DECIMAL 时"
                "建议核对精度并在必要时 cast_decimal(p,s)。"
            ),
        ],
    },
    {
        "engines": ("*", "doris"),
        "topic": "encoding",
        "title": "字符集与质量规则编码注意事项",
        "rules": [
            "含中文的正则质量规则必须全程保持 UTF-8 编码，避免在 Windows GBK 终端下退化为问号。",
            "质量规则只能使用 not_null / regex 且 action=reject，模型不生成 quality_rules。",
        ],
    },
]


def query_dialect_skills(
    source_engine: str, target_engine: str, topic: str | None = None
) -> list[dict[str, Any]]:
    """按引擎对与主题检索结构化迁移方言知识。"""
    src = source_engine.strip().lower()
    tgt = target_engine.strip().lower()
    topic_norm = (topic or "").strip().lower()

    matched: list[dict[str, Any]] = []
    for item in _DIALECT_SKILLS:
        s_pat, t_pat = item["engines"]
        if s_pat not in ("*", src) or t_pat not in ("*", tgt):
            continue
        if (
            topic_norm
            and topic_norm not in item["topic"]
            and topic_norm not in item["title"].lower()
        ):
            continue
        matched.append(
            {
                "topic": item["topic"],
                "title": item["title"],
                "rules": item["rules"],
            }
        )
    return matched


# --------------------------------------------------------------------------
# 工厂：装配探查期只读工具注册表
# --------------------------------------------------------------------------


def build_discovery_registry(
    source: EndpointContext, target: EndpointContext
) -> AgentToolRegistry:
    """为指定两端上下文装配 Tier 1 只读工具集。"""
    registry = AgentToolRegistry()

    def _pick(side: str) -> EndpointContext:
        return source if side == "source" else target

    def _list_tables(args: ListTablesArgs) -> dict[str, Any]:
        endpoint = _pick(args.side)
        kw = (args.keyword or "").strip().lower()
        tables = []
        for table in endpoint.tables:
            name = str(table.get("name") or "")
            if kw and kw not in name.lower():
                continue
            tables.append(
                {
                    "name": name,
                    "column_count": len(table.get("columns") or []),
                    "max_level": table.get("max_level", "L2"),
                }
            )
        return {
            "side": args.side,
            "datasource": endpoint.name,
            "engine": endpoint.type,
            "total_matched": len(tables),
            "tables": tables[: args.limit],
        }

    def _describe_table(args: DescribeTableArgs) -> dict[str, Any]:
        endpoint = _pick(args.side)
        table = endpoint.find_table(args.table_name)
        if table is None:
            return {
                "found": False,
                "side": args.side,
                "table_name": args.table_name,
                "hint": "表不存在于探查元数据中，可先调用 list_tables 查看可用表名",
            }
        columns = [
            {
                "name": col.get("name"),
                "type": col.get("type"),
                "nullable": col.get("nullable"),
                "required": col.get("required"),
                "default": col.get("default"),
                "level": col.get("level", "L2"),
                "category": col.get("category"),
            }
            for col in (table.get("columns") or [])
        ]
        return {
            "found": True,
            "side": args.side,
            "engine": endpoint.type,
            "table_name": table.get("name"),
            "max_level": table.get("max_level", "L2"),
            "columns": columns,
        }

    def _check_type(args: CheckTypeCompatibilityArgs) -> dict[str, Any]:
        spec, parse_err = parse_transform(args.transform)
        if parse_err is not None:
            return {"compatible": False, "reason": parse_err}
        mapping = NormalizedFieldMapping(
            source_field="src",
            target_field="tgt",
            raw_transform=args.transform,
            transform=spec,
        )
        err = check_mapping_type_compatibility(mapping, args.source_type, args.target_type)
        if err is not None:
            return {"compatible": False, "reason": err}
        return {
            "compatible": True,
            "canonical_transform": spec.canonical if spec else None,
        }

    def _lookup_operator(args: LookupOperatorArgs) -> dict[str, Any]:
        detail = get_operator(args.operator_id)
        if detail is None:
            return {"found": False, "operator_id": args.operator_id}
        return {
            "found": True,
            "operator_id": detail.operator_id,
            "type": detail.type.value,
            "description": detail.description,
            "attributes": [
                {
                    "name": attr.name,
                    "type": attr.type.value,
                    "required": attr.required,
                    "default": attr.default,
                    "enum_values": attr.enum_values,
                    "description": attr.description,
                }
                for attr in detail.attributes
            ],
            "dialect_constraints": detail.dialect_constraints,
        }

    def _query_dialect(args: QueryDialectSkillArgs) -> dict[str, Any]:
        items = query_dialect_skills(args.source_engine, args.target_engine, args.topic)
        return {"count": len(items), "skills": items}

    registry.register(
        ReadOnlyToolSpec(
            name="list_tables",
            description=(
                "按可选关键词列出源端或目标端全部已探查表名"
                "（突破初始上下文 20 表截断限制）"
            ),
            args_model=ListTablesArgs,
            handler=_list_tables,
        )
    )
    registry.register(
        ReadOnlyToolSpec(
            name="describe_table",
            description="查询指定表的完整列定义、类型、可空性与敏感分级（不含原始样本值）",
            args_model=DescribeTableArgs,
            handler=_describe_table,
        )
    )
    registry.register(
        ReadOnlyToolSpec(
            name="check_type_compatibility",
            description=(
                "用确定性规则检查源字段类型与目标字段类型是否兼容，"
                "以及是否需要显式 cast 转换"
            ),
            args_model=CheckTypeCompatibilityArgs,
            handler=_check_type,
        )
    )
    registry.register(
        ReadOnlyToolSpec(
            name="lookup_operator_detail",
            description="查询受管算子注册表中指定算子的完整属性规格、必填项与方言约束",
            args_model=LookupOperatorArgs,
            handler=_lookup_operator,
        )
    )
    registry.register(
        ReadOnlyToolSpec(
            name="query_dialect_skill",
            description="检索跨数据库引擎迁移的方言约束与常见类型/DDL 陷阱",
            args_model=QueryDialectSkillArgs,
            handler=_query_dialect,
        )
    )
    return registry
