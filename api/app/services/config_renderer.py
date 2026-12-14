"""SeaTunnel 作业配置渲染（FR-13）。

**为什么用模板渲染而不是让模型生成配置**：
HOCON 的结构完全由 EtlPlan 决定，确定性渲染可复现、可测试；
而让模型写配置会产出「语义正确但语法无效」的结果——那类错误要到 T-08 门禁
才暴露，返工成本远高于在这里用模板兜住。

**凭据不落明文（FR-03）**：凭据类属性一律渲染成 ``${VAR}`` 占位符，
由控制面在执行时（T-15）注入，配置文件本身不含任何口令。

**字段映射落地**：
当 ``plan["field_mappings"]`` 非空时，确定性编译为 SeaTunnel 2.3.13 原生 Transform：
  - 仅含同名选择 / 字段重命名 → ``FieldMapper`` Transform；
  - 包含受控白名单字段转换 → ``Sql`` Transform（单步完成选择、转换与重命名）；
  - 通过 ``plugin_input`` / ``plugin_output`` 严格串联 ``source -> transform -> sink``。
"""

import json
from typing import Any

from app.core.errors import ModelOutputInvalid
from app.services.endpoint_context import EndpointContext
from app.services.field_mapping import (
    NormalizedFieldMapping,
    validate_field_mappings,
)

# 属性名最后一段命中这些词，其**值**就要占位化，绝不落明文：
#   - 凭据类：FR-03 的硬要求；
#   - 连接端点类：按数据源登记信息注入——模型填的目标地址不可信。
_PLACEHOLDER_TAILS = frozenset(
    {
        "password",
        "passwd",
        "username",
        "user",
        "token",
        "access_key",
        "secret_key",
        "url",
        "fenodes",
        "host",
        "port",
    }
)

# 由**渲染器**按运行上下文自动生成、不要求方案提供的属性。
# 注意与上面的区别：这些属性的值是实打实写进配置的（不占位化），
# 只是不指望方案来提供它们——门禁不该因此判方案不合格。
_RENDERER_SUPPLIED_TAILS = frozenset({"label-prefix", "plugin_input", "plugin_output"})

# Doris Sink 的幂等标签前缀（SPEC §11.1 V2：按作业全局唯一，用 run_id 天然满足 FR-27）
_LABEL_PREFIX_OPERATOR = "seatunnel.sink.Doris"

# 字段映射链路使用的确定性流名
SOURCE_STREAM_NAME = "source_stream"
MAPPED_STREAM_NAME = "mapped_stream"


def is_injected_attribute(attribute_name: str) -> bool:
    """该属性的值是否由控制面在执行时注入（因而必须占位化）。"""
    return attribute_name.rsplit(".", 1)[-1].lower() in _PLACEHOLDER_TAILS


def requires_plan_attribute(attribute_name: str) -> bool:
    """门禁是否应要求方案提供该属性。

    凭据与连接端点由控制面注入、label-prefix 与数据流绑定名由渲染器生成——
    均不该由方案负责，因此门禁对它们一律不做必填校验。
    """
    tail = attribute_name.rsplit(".", 1)[-1].lower()
    return tail not in _PLACEHOLDER_TAILS and tail not in _RENDERER_SUPPLIED_TAILS


def _hocon_string(value: str) -> str:
    return json.dumps(value, ensure_ascii=False)


def _render_value(attribute_name: str, value: Any, *, endpoint: str) -> str:
    """渲染单个属性值。"""
    if value in ("${TARGET_TABLE}", "etl-${RUN_LABEL}"):
        return f'"{value}"'
    if is_injected_attribute(attribute_name):
        # 占位符只表达“运行时从哪一端注入”，绝不复用模型给出的潜在敏感值。
        tail = attribute_name.rsplit(".", 1)[-1].upper()
        return f'"${{{endpoint}_{tail}}}"'

    if isinstance(value, bool):
        return '"true"' if value else '"false"'
    if isinstance(value, (int, float)):
        return str(value)
    if isinstance(value, list):
        items = ", ".join(_hocon_string(str(item)) for item in value)
        return f"[{items}]"
    if isinstance(value, dict):
        # SeaTunnel 的 doris.config 等 MAP 属性必须保留 HOCON 结构，不能字符串化。
        items = ", ".join(
            f"{key} = {_render_value(key, item, endpoint=endpoint)}"
            for key, item in value.items()
        )
        return "{ " + items + " }"
    if value is None:
        return "null"
    return _hocon_string(str(value))


def _pick_step(steps: list[dict[str, Any]], role: str) -> dict[str, Any]:
    for step in steps:
        if step.get("role") == role:
            return step
    raise ModelOutputInvalid(f"方案缺少 {role} 算子，无法渲染配置")


def _render_operator_block(
    step: dict[str, Any],
    *,
    endpoint: str,
    extra_attributes: dict[str, Any] | None = None,
) -> str:
    operator_name = step["operator_id"].rsplit(".", 1)[-1]
    # 在副本上补充系统属性，避免渲染动作反向修改已冻结或待冻结的方案对象。
    attributes: dict[str, Any] = dict(step.get("attributes") or {})
    attributes.update(extra_attributes or {})

    lines = [f"  {operator_name} {{"]
    for name, value in attributes.items():
        lines.append(f"    {name} = {_render_value(name, value, endpoint=endpoint)}")
    lines.append("  }")
    return "\n".join(lines)


def _render_field_mapper_transform(
    mappings: list[NormalizedFieldMapping],
    *,
    input_stream: str,
    output_stream: str,
) -> str:
    """将纯投影/重命名映射渲染为 SeaTunnel FieldMapper Transform 块。"""
    lines = [
        "  FieldMapper {",
        f"    plugin_input = {_hocon_string(input_stream)}",
        f"    plugin_output = {_hocon_string(output_stream)}",
        "    field_mapper = {",
    ]
    for item in mappings:
        lines.append(f"      {item.source_field} = {_hocon_string(item.target_field)}")
    lines.extend(["    }", "  }"])
    return "\n".join(lines)


def _render_sql_transform(
    mappings: list[NormalizedFieldMapping],
    *,
    input_stream: str,
    output_stream: str,
) -> str:
    """将含受控类型/字符串转换的字段映射渲染为 SeaTunnel Sql Transform 块。"""
    select_clause = ", ".join(item.to_sql_select_item() for item in mappings)
    query = f"SELECT {select_clause} FROM {input_stream}"
    return "\n".join(
        [
            "  Sql {",
            f"    plugin_input = {_hocon_string(input_stream)}",
            f"    plugin_output = {_hocon_string(output_stream)}",
            f"    query = {_hocon_string(query)}",
            "  }",
        ]
    )


def _build_field_mapping_transform(
    raw_mappings: Any,
    *,
    input_stream: str,
    output_stream: str,
) -> str | None:
    """把 ``plan["field_mappings"]`` 编译为确定性 Transform 块。

    - 空映射返回 ``None``（不强行添加无意义 transform）；
    - 非法映射或不支持的转换抛出 :class:`ModelOutputInvalid`，绝不静默忽略。
    """
    mappings, problems = validate_field_mappings(raw_mappings)
    if problems:
        raise ModelOutputInvalid("字段映射无法渲染为可执行配置：" + "；".join(problems))
    if not mappings:
        return None
    if any(item.has_transform for item in mappings):
        return _render_sql_transform(
            mappings, input_stream=input_stream, output_stream=output_stream
        )
    return _render_field_mapper_transform(
        mappings, input_stream=input_stream, output_stream=output_stream
    )


def _build_source_extra(source_step: dict[str, Any]) -> dict[str, Any]:
    if source_step.get("operator_id") == "seatunnel.source.Jdbc":
        return {
            "url": "${SOURCE_URL}",
            "user": "${SOURCE_USER}",
            "password": "${SOURCE_PASSWORD}",
        }
    return {}


def _build_sink_extra(sink_step: dict[str, Any]) -> dict[str, Any]:
    if sink_step.get("operator_id") == _LABEL_PREFIX_OPERATOR:
        # 影子表写入需要全局唯一的导入标签；用 run_id 前缀同时满足幂等（FR-27）
        return {
            "fenodes": "${TARGET_FENODES}",
            "username": "${TARGET_USERNAME}",
            "password": "${TARGET_PASSWORD}",
            "sink.label-prefix": "etl-${RUN_LABEL}",
            # 真正执行只能写准备单指定的影子表；模型填的正式表不可直达数据面。
            "table": "${TARGET_TABLE}",
            "doris.config": {"format": "json", "read_json_by_line": "true"},
        }
    return {}


def render_seatunnel_config(
    *,
    plan: dict[str, Any],
    source: EndpointContext,
    target: EndpointContext,
    run_id: str,
    parallelism: int = 2,
) -> str:
    """把 EtlPlan 渲染成可提交给 SeaTunnel 的 HOCON 配置文本。"""
    steps: list[dict[str, Any]] = list(plan.get("steps") or [])
    source_step = _pick_step(steps, "source")
    sink_step = _pick_step(steps, "sink")

    source_extra = _build_source_extra(source_step)
    sink_extra = _build_sink_extra(sink_step)

    transform_block = _build_field_mapping_transform(
        plan.get("field_mappings"),
        input_stream=SOURCE_STREAM_NAME,
        output_stream=MAPPED_STREAM_NAME,
    )

    if transform_block is not None:
        source_extra["plugin_output"] = SOURCE_STREAM_NAME
        sink_extra["plugin_input"] = MAPPED_STREAM_NAME

    header = "\n".join(
        [
            "# ============================================================",
            "# ETLA-Agent 生成的作业配置候选（FR-13）",
            f"# 方案：{plan.get('name', '')}",
            f"# run_id：{run_id}",
            f"# 源端：{source.name}　　目标端：{target.name}",
            "# ⚠ 凭据以 ${VAR} 占位，由控制面在执行时注入（FR-03），配置不落明文",
            "# ============================================================",
        ]
    )

    sections = [
        "\n".join(
            [
                "env {",
                f"  parallelism = {parallelism}",
                '  job.mode = "BATCH"',
                "}",
            ]
        ),
        "\n".join(
            [
                "source {",
                _render_operator_block(
                    source_step, endpoint="SOURCE", extra_attributes=source_extra
                ),
                "}",
            ]
        ),
    ]

    if transform_block is not None:
        sections.append("\n".join(["transform {", transform_block, "}"]))

    sections.append(
        "\n".join(
            [
                "sink {",
                _render_operator_block(
                    sink_step, endpoint="TARGET", extra_attributes=sink_extra
                ),
                "}",
            ]
        )
    )

    body = "\n\n".join(sections)
    return f"{header}\n\n{body}\n"
