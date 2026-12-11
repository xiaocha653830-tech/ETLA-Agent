"""Tier 1 只读 Agent 工具层（v2.0 P1）。

与 ``app.services.tool_broker``（Tier 2 副作用唯一出口）严格分层：
  - Tier 1 工具全部 ``side_effect=False``，由 LLM 在受限 ReAct 循环内按需调用；
  - 所有工具入参经 Pydantic 校验、出参绝不携带明文凭据或未脱敏原始 PII 行；
  - 单次运行受步数上限与重复调用检测保护，防止死循环与 Token 失控。
"""

from app.services.agent_tools.registry import (
    DEFAULT_MAX_TOOL_CALLS,
    AgentToolRegistry,
    ReactResult,
    ReadOnlyToolSpec,
    run_react_json_loop,
)
from app.services.agent_tools.schema_tools import build_discovery_registry

__all__ = [
    "DEFAULT_MAX_TOOL_CALLS",
    "AgentToolRegistry",
    "ReactResult",
    "ReadOnlyToolSpec",
    "build_discovery_registry",
    "run_react_json_loop",
]
