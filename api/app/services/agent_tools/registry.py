"""Tier 1 只读工具注册表与受限 ReAct 循环执行器。"""

import json
import logging
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Any

from pydantic import BaseModel, ValidationError

from app.services.llm import (
    LLMClient,
    Message,
    ToolCall,
    ToolDefinition,
    extract_json,
)

logger = logging.getLogger(__name__)

# 单次 ReAct 循环最多允许的工具调用次数，防止陷入无效探索死循环。
DEFAULT_MAX_TOOL_CALLS = 6


@dataclass(frozen=True)
class ReadOnlyToolSpec:
    """一个只读 Agent 工具的契约。"""

    name: str
    description: str
    args_model: type[BaseModel]
    handler: Callable[[Any], dict[str, Any]]

    def to_definition(self) -> ToolDefinition:
        schema = self.args_model.model_json_schema()
        schema.pop("title", None)
        return ToolDefinition(
            name=self.name,
            description=self.description,
            parameters=schema,
        )


class AgentToolRegistry:
    """只读工具注册表：负责 Schema 导出、入参边界校验与安全异常收敛。"""

    def __init__(self) -> None:
        self._tools: dict[str, ReadOnlyToolSpec] = {}

    def register(self, spec: ReadOnlyToolSpec) -> None:
        if not spec.name:
            raise ValueError("只读工具名不能为空")
        if spec.name in self._tools:
            raise ValueError(f"只读工具已注册：{spec.name}")
        self._tools[spec.name] = spec

    @property
    def tool_names(self) -> list[str]:
        return sorted(self._tools)

    def definitions(self) -> list[ToolDefinition]:
        return [spec.to_definition() for spec in self._tools.values()]

    def invoke(self, name: str, raw_arguments: dict[str, Any]) -> dict[str, Any]:
        """执行只读工具；任何校验或运行时错误收敛为结构化 Observation。"""
        spec = self._tools.get(name)
        if spec is None:
            return {"ok": False, "error": f"工具未注册：{name}"}

        if "_parse_error" in raw_arguments:
            return {"ok": False, "error": str(raw_arguments["_parse_error"])}

        try:
            validated = spec.args_model.model_validate(raw_arguments)
        except ValidationError as exc:
            errors = [
                f"{'.'.join(str(part) for part in err['loc'])}: {err['msg']}"
                for err in exc.errors()
            ]
            return {"ok": False, "error": "工具参数校验失败", "details": errors[:5]}

        try:
            data = spec.handler(validated)
        except Exception as exc:  # noqa: BLE001 —— 工具异常收敛为 Observation，不炸毁状态机
            logger.warning("只读工具执行异常 tool=%s err=%s", name, exc)
            return {"ok": False, "error": f"工具执行失败（{exc.__class__.__name__}）"}

        return {"ok": True, "data": data}


@dataclass(frozen=True)
class ReactResult:
    """一次受限 ReAct 循环的产出。"""

    parsed: dict[str, Any]
    tool_trace: list[dict[str, Any]]
    exhausted: bool = False


def _call_signature(call: ToolCall) -> str:
    try:
        args_key = json.dumps(call.arguments, sort_keys=True, ensure_ascii=False, default=str)
    except TypeError:
        args_key = repr(call.arguments)
    return f"{call.name}:{args_key}"


def _summarize_observation(obs: dict[str, Any]) -> str:
    if not obs.get("ok"):
        return str(obs.get("error") or "调用失败")[:200]
    text = json.dumps(obs.get("data"), ensure_ascii=False, default=str)
    return text[:200] + ("…" if len(text) > 200 else "")


def run_react_json_loop(
    *,
    llm: LLMClient,
    initial_messages: Sequence[Message],
    registry: AgentToolRegistry,
    max_tool_calls: int = DEFAULT_MAX_TOOL_CALLS,
) -> ReactResult:
    """执行受限 ReAct 循环并最终收敛为结构化 JSON 对象。

    - 若模型首轮直接输出 JSON（不调工具），仅消耗 1 次模型调用；
    - 若模型发出 ``tool_calls``，通过 ``registry`` 执行只读工具并回传 Observation；
    - 检测到重复调用或达到 ``max_tool_calls`` 上限时，强制要求模型输出最终 JSON。
    """
    messages: list[Message] = list(initial_messages)
    tools = registry.definitions()
    trace: list[dict[str, Any]] = []
    seen_signatures: set[str] = set()
    calls_used = 0

    while True:
        response = llm.complete_with_tools(messages, tools)
        if not response.tool_calls:
            return ReactResult(
                parsed=extract_json(response.content),
                tool_trace=trace,
                exhausted=False,
            )

        assistant_calls = tuple(
            {
                "id": call.id,
                "type": "function",
                "function": {
                    "name": call.name,
                    "arguments": json.dumps(call.arguments, ensure_ascii=False, default=str),
                },
            }
            for call in response.tool_calls
        )
        messages.append(
            Message(
                role="assistant",
                content=response.content,
                tool_calls=assistant_calls,
            )
        )

        budget_hit = False
        for call in response.tool_calls:
            if calls_used >= max_tool_calls:
                budget_hit = True
                obs: dict[str, Any] = {
                    "ok": False,
                    "error": (
                        f"已达工具调用上限（{max_tool_calls} 次），"
                        "请基于已有信息直接输出最终 JSON"
                    ),
                }
                messages.append(
                    Message(
                        role="tool",
                        name=call.name,
                        tool_call_id=call.id,
                        content=json.dumps(obs, ensure_ascii=False),
                    )
                )
                continue

            calls_used += 1
            sig = _call_signature(call)
            started = time.perf_counter()
            if sig in seen_signatures:
                obs = {
                    "ok": False,
                    "error": "检测到重复的相同工具调用，请勿重复探查，基于已返回信息继续决策",
                }
            else:
                seen_signatures.add(sig)
                obs = registry.invoke(call.name, call.arguments)
            duration_ms = int((time.perf_counter() - started) * 1000)

            trace.append(
                {
                    "tool": call.name,
                    "arguments": call.arguments,
                    "ok": bool(obs.get("ok")),
                    "duration_ms": duration_ms,
                    "summary": _summarize_observation(obs),
                }
            )
            messages.append(
                Message(
                    role="tool",
                    name=call.name,
                    tool_call_id=call.id,
                    content=json.dumps(obs, ensure_ascii=False, default=str),
                )
            )

        if budget_hit or calls_used >= max_tool_calls:
            messages.append(
                Message(
                    role="user",
                    content=(
                        f"只读工具调用已达上限（{max_tool_calls} 次）。"
                        "请不再调用任何工具，直接输出符合要求的最终 JSON 对象。"
                    ),
                )
            )
            final_parsed = llm.complete_json(messages)
            return ReactResult(parsed=final_parsed, tool_trace=trace, exhausted=True)
