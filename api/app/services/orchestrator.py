"""需求生成状态机（M3，FR-08 ~ FR-14；技术选型见 SPEC §2「LangGraph + PostgresSaver」）。

图结构（线性主链 + 两个提前出口）：

    parse_requirement ──► match_operators ──► generate_plan ──► generate_config ──► END
           │                     │
      interrupt               不支持
       （FR-09）              （FR-14）
           ▼                     ▼
         暂停                   END

三条设计原则：

  1. **图是纯函数式的** —— 节点不访问数据库，两端上下文在入图前备好。
     因此状态机可以完全脱离 PostgreSQL 做单元测试（checkpointer 换成 ``InMemorySaver``）。
  2. **澄清中断用 LangGraph 原生 ``interrupt``** —— 暂停时由 checkpointer 自动保存断点，
     ``Command(resume=...)`` 从断点续跑，不重跑已完成阶段（FR-10）。
  3. **服务端独立校验模型输出** —— 模型给出的算子标识必须命中 M4 注册表，
     否则一律判为「不支持」。提示词约束不了幻觉，只有校验能（FR-14）。
"""

import logging
import threading
from contextlib import contextmanager
from typing import Any, TypedDict

from langgraph.graph import END, START, StateGraph
from langgraph.types import interrupt

from app.core.config import settings
from app.core.errors import AppError, ModelOutputInvalid
from app.registry.catalog import get_operator
from app.services.agent_tools import (
    DEFAULT_MAX_TOOL_CALLS,
    build_discovery_registry,
    run_react_json_loop,
)
from app.services.config_renderer import render_seatunnel_config
from app.services.endpoint_context import EndpointContext
from app.services.field_mapping import parse_transform
from app.services.gate import CheckStatus, run_gate
from app.services.llm import LLMClient
from app.services.prompts import (
    build_operator_messages,
    build_parse_messages,
    build_plan_messages,
    build_repair_messages,
)
from app.services.semantic import (
    MappingCandidateRetriever,
    MetadataScope,
    SemanticOverlay,
    merge_profile_with_overlay,
)

logger = logging.getLogger(__name__)

# 澄清轮次上限：超过后不再追问，直接把已得到的方案交出去并附警告。
# 用「已收集的补充参数个数」而非循环计数——节点在 resume 时会重新执行，
# 局部计数器会被重置，只有 state 里的数据是跨断点可靠的。
MAX_CLARIFICATION_PARAMS = 10

# 门禁自检与反思修复上限：避免模型陷入无效重试死循环，控制延迟与 Token 成本。
MAX_REPAIR_ATTEMPTS = 2


class GenerationState(TypedDict, total=False):
    """图的共享状态。

    ⚠ 所有字段都必须是 **JSON 可序列化**的——PostgresSaver 会把每个断点写成 JSON，
    塞 dataclass 会在保存 checkpoint 时失败。
    """

    # 稳定输入：从建图到恢复都不应变化，也是配置渲染与制品追踪的依据。
    run_id: str
    requirement: str
    source_datasource_id: str
    target_datasource_id: str
    source_context: str
    target_context: str
    source_meta: dict[str, Any]
    target_meta: dict[str, Any]

    # 需求理解阶段：补充答案跨 checkpoint 累积，parsed 可在每轮澄清后重新生成。
    clarifications: dict[str, Any]
    parsed: dict[str, Any]
    pending_questions: list[dict[str, Any]]

    # 算子匹配阶段：不支持是正常业务出口，不应被包装成系统异常。
    supported: bool
    steps: list[dict[str, Any]]
    unsupported_reason: str

    # 最终产物：结构化方案先生成，确定性配置随后由方案渲染。
    plan: dict[str, Any]
    config: str
    warnings: list[str]

    # P0/P1 自检反思、语义检索与只读探查闭环轨迹（均保持 JSON 可序列化，兼容 PostgresSaver）。
    render_error: str
    gate_report: dict[str, Any]
    repair_attempts: int
    repair_history: list[dict[str, Any]]
    tool_trace: list[dict[str, Any]]
    semantic_retrieval_used: bool
    semantic_candidate_count: int
    analysis_evidence_text: str


# --------------------------------------------------------------------------
# 模型输出的清洗与校验
# --------------------------------------------------------------------------


def _normalize_questions(raw: Any) -> list[dict[str, Any]]:
    # 模型输出位于信任边界之外：只保留满足最小契约的对象，并限制文本与选项规模。
    questions: list[dict[str, Any]] = []
    for item in raw or []:
        if not isinstance(item, dict):
            continue
        key = str(item.get("key") or "").strip()
        question = str(item.get("question") or "").strip()
        if not key or not question:
            continue
        questions.append(
            {
                "key": key[:64],
                "question": question[:500],
                "hint": (str(item["hint"])[:500] if item.get("hint") else None),
                "options": [str(option) for option in (item.get("options") or [])][:10],
            }
        )
    return questions


def _normalize_answers(raw: Any) -> dict[str, Any]:
    """把 resume 传入的内容规范成 ``{key: value}``。"""
    if isinstance(raw, dict):
        answers = raw.get("answers") if "answers" in raw else raw
        if isinstance(answers, dict):
            return {str(key): value for key, value in answers.items()}
    return {}


def _normalize_steps(raw: Any) -> list[dict[str, Any]]:
    steps: list[dict[str, Any]] = []
    for index, item in enumerate(raw or [], start=1):
        if not isinstance(item, dict):
            continue
        operator_id = str(item.get("operator_id") or "").strip()
        role = str(item.get("role") or "").strip().lower()
        if not operator_id or role not in ("source", "transform", "sink"):
            continue
        attributes = item.get("attributes")
        steps.append(
            {
                "step_id": str(item.get("step_id") or f"step{index}")[:64],
                "operator_id": operator_id[:128],
                "role": role,
                "attributes": attributes if isinstance(attributes, dict) else {},
                "note": (str(item["note"])[:200] if item.get("note") else None),
            }
        )
    return steps


def _normalize_mappings(raw: Any) -> list[dict[str, Any]]:
    mappings: list[dict[str, Any]] = []
    for item in raw or []:
        if not isinstance(item, dict):
            continue
        source_field = str(item.get("source_field") or "").strip()
        target_field = str(item.get("target_field") or "").strip()
        if not source_field or not target_field:
            continue
        raw_transform = item.get("transform")
        transform_text = (
            raw_transform.strip()
            if isinstance(raw_transform, str) and raw_transform.strip()
            else None
        )
        if transform_text is not None:
            spec, err = parse_transform(transform_text)
            # 命中白名单时规范化为标准标识；未命中时原样保留，交由门禁/渲染器明确报错，不静默丢弃。
            if err is None and spec is not None:
                transform_value: str | None = spec.canonical
            elif err is None:
                transform_value = None
            else:
                transform_value = transform_text
        else:
            transform_value = None

        level = item.get("sensitivity_level")
        mappings.append(
            {
                "source_field": source_field,
                "target_field": target_field,
                "transform": transform_value,
                "sensitivity_level": (
                    str(level) if isinstance(level, str) and level in _LEVELS else None
                ),
            }
        )
    return mappings


_LEVELS = frozenset({"L1", "L2", "L3", "L4"})


# --------------------------------------------------------------------------
# 图构建
# --------------------------------------------------------------------------


def build_generation_graph(
    llm: LLMClient,
    checkpointer: Any,
    *,
    max_repair_attempts: int = MAX_REPAIR_ATTEMPTS,
    max_tool_calls: int = DEFAULT_MAX_TOOL_CALLS,
    semantic_retriever: MappingCandidateRetriever | None = None,
    source_overlay: SemanticOverlay | None = None,
    target_overlay: SemanticOverlay | None = None,
    tenant_id: str = "default",
    project_id: str = "default",
):
    """编译状态机。

    :param llm: 模型客户端；测试传 :class:`FakeLLMClient`
    :param checkpointer: 断点存储；生产用 ``PostgresSaver``，测试用 ``InMemorySaver``
    :param max_repair_attempts: 确定性门禁未通过时的最大反思修复轮次（默认 2）
    :param max_tool_calls: 需求探查阶段的只读工具调用上限（默认 6）
    :param semantic_retriever: 可选四信号语义映射检索器（ETLA P3，未注入或故障时自动降级）
    """

    def parse_requirement(state: GenerationState) -> dict[str, Any]:
        """解析需求并按需通过 Tier 1 只读工具主动探查（ReAct 循环）。

        **不在这里 interrupt** —— 提问交给独立的 ``ask_clarification`` 节点。
        拆开的原因：节点在 resume 时会整体重新执行，若把 LLM 调用和 interrupt
        放在同一节点，每次恢复都要重复调用一次模型。拆开后解析结果会随
        ``pending_questions`` 存进 state，恢复时无需重算。
        """
        clarifications = dict(state.get("clarifications") or {})
        warnings = list(state.get("warnings") or [])
        prior_trace = list(state.get("tool_trace") or [])

        source_ctx = EndpointContext(**state["source_meta"])
        target_ctx = EndpointContext(**state["target_meta"])
        registry = build_discovery_registry(source_ctx, target_ctx)

        react = run_react_json_loop(
            llm=llm,
            initial_messages=build_parse_messages(
                requirement=state["requirement"],
                source_context=state["source_context"],
                target_context=state["target_context"],
                clarifications=clarifications,
                analysis_evidence=str(state.get("analysis_evidence_text") or ""),
            ),
            registry=registry,
            max_tool_calls=max_tool_calls,
        )
        parsed = react.parsed
        if react.exhausted:
            warnings.append(
                f"主动探查只读工具调用已达上限（{max_tool_calls} 次），已基于已获取信息收敛。"
            )
        questions = _normalize_questions(parsed.get("need_clarification"))

        if questions and len(clarifications) >= MAX_CLARIFICATION_PARAMS:
            # 已达澄清上限，不再追问，带着问题继续（方案可能不完整）
            warnings.append(
                f"澄清轮次已达上限（{MAX_CLARIFICATION_PARAMS} 项），方案可能不完整，请人工复核。"
            )
            questions = []

        return {
            "parsed": parsed,
            "clarifications": clarifications,
            "pending_questions": questions,
            "warnings": warnings,
            "tool_trace": prior_trace + react.tool_trace,
        }

    def ask_clarification(state: GenerationState) -> dict[str, Any]:
        """向用户提问并等待补充（FR-09）。

        整个节点只做一件事：把 ``pending_questions`` 抛给用户，拿到答案并入
        ``clarifications``，然后交回 ``parse_requirement`` 重新解析。
        resume 时本节点会重新执行，``interrupt()`` 直接返回用户提交的答案。
        """
        answers = interrupt({"questions": state.get("pending_questions") or []})
        merged = dict(state.get("clarifications") or {})
        # 同 key 的新回答覆盖旧值，使用户可以在后续澄清中修正先前输入。
        merged.update(_normalize_answers(answers))
        return {"clarifications": merged, "pending_questions": []}

    def match_operators(state: GenerationState) -> dict[str, Any]:
        """在受管清单内选择算子；选不中即判「不支持」（FR-11 / FR-14）。"""
        response = llm.complete_json(
            build_operator_messages(
                requirement=state["requirement"],
                parsed=state.get("parsed") or {},
                source_context=state["source_context"],
                target_context=state["target_context"],
                clarifications=state.get("clarifications") or {},
                analysis_evidence=str(state.get("analysis_evidence_text") or ""),
            )
        )

        if not response.get("supported"):
            reason = str(response.get("reason") or "").strip() or "当前算子不支持该需求"
            logger.info("算子匹配判定为不支持：%s", reason)
            return {"supported": False, "unsupported_reason": reason, "steps": []}

        steps = _normalize_steps(response.get("steps"))
        if not steps:
            return {
                "supported": False,
                "unsupported_reason": "模型未给出任何可用算子",
                "steps": [],
            }

        # 幻觉拦截：模型可能返回一个「看起来合理」但并不存在的算子标识
        unknown = [
            step["operator_id"]
            for step in steps
            if get_operator(step["operator_id"]) is None
        ]
        # 注册表是最终可信边界；即使提示词已限制候选，仍不能直接信任模型输出。
        if unknown:
            reason = f"模型返回了未注册的算子：{'、'.join(unknown)}"
            logger.warning("算子幻觉已拦截：%s", unknown)
            return {"supported": False, "unsupported_reason": reason, "steps": []}

        return {"supported": True, "steps": steps, "unsupported_reason": ""}

    def generate_plan(state: GenerationState) -> dict[str, Any]:
        """生成结构化方案（FR-12）；若装配了语义检索器，先注入四信号映射候选矩阵。"""
        parsed = state.get("parsed") or {}
        warnings = list(state.get("warnings") or [])
        mapping_candidates_text = ""
        semantic_used = False
        semantic_candidate_count = 0

        if semantic_retriever is not None:
            src_ctx = EndpointContext(**state["source_meta"])
            tgt_ctx = EndpointContext(**state["target_meta"])
            src_tbl = str(parsed.get("source_table") or "")
            tgt_tbl = str(parsed.get("target_table") or "")
            src_table_meta = src_ctx.find_table(src_tbl)
            tgt_table_meta = tgt_ctx.find_table(tgt_tbl)
            if src_table_meta is not None and tgt_table_meta is not None:
                src_scope = MetadataScope(
                    tenant_id=tenant_id,
                    project_id=project_id,
                    datasource_id=src_ctx.datasource_id,
                    profile_id=src_ctx.profile_id or "latest",
                    engine=src_ctx.type,
                )
                tgt_scope = MetadataScope(
                    tenant_id=tenant_id,
                    project_id=project_id,
                    datasource_id=tgt_ctx.datasource_id,
                    profile_id=tgt_ctx.profile_id or "latest",
                    engine=tgt_ctx.type,
                )
                # auto_sync_safe_enums=True：自动抽取 L1/L2 低基数安全样本值，L3/L4 硬拦截
                src_docs = merge_profile_with_overlay(
                    scope=src_scope,
                    tables=[src_table_meta],
                    overlay=source_overlay,
                    auto_sync_safe_enums=True,
                ).docs
                tgt_docs = merge_profile_with_overlay(
                    scope=tgt_scope,
                    tables=[tgt_table_meta],
                    overlay=target_overlay,
                    auto_sync_safe_enums=True,
                ).docs
                matrix = semantic_retriever.retrieve(
                    source_docs=src_docs,
                    target_docs=tgt_docs,
                    target_scope=tgt_scope,
                    source_table=src_tbl,
                    target_table=tgt_tbl,
                )
                semantic_used = True
                semantic_candidate_count = sum(len(c.candidates) for c in matrix.columns)
                mapping_candidates_text = matrix.to_prompt_text()
                if matrix.degraded and matrix.degraded_reason:
                    warnings.append(matrix.degraded_reason)

        response = llm.complete_json(
            build_plan_messages(
                parsed=parsed,
                steps=state.get("steps") or [],
                source_context=state["source_context"],
                target_context=state["target_context"],
                clarifications=state.get("clarifications") or {},
                mapping_candidates=mapping_candidates_text,
                analysis_evidence=str(state.get("analysis_evidence_text") or ""),
            )
        )

        unmapped = response.get("unmapped_source_fields") or []
        if unmapped:
            joined = "、".join(str(item) for item in unmapped)
            warnings.append(f"以下源字段未映射到目标端：{joined}")
        warnings.extend(str(item) for item in (response.get("warnings") or []))

        normalized_mappings = _normalize_mappings(response.get("field_mappings"))
        for mapping in normalized_mappings:
            if mapping.get("transform") is not None:
                _, err = parse_transform(mapping["transform"])
                if err is not None:
                    warnings.append(
                        f"字段 {mapping['source_field']} -> {mapping['target_field']}：{err}"
                    )

        parsed = state.get("parsed") or {}
        plan: dict[str, Any] = {
            "name": str(
                response.get("name") or parsed.get("understood") or "未命名方案"
            )[:128],
            "description": str(response.get("description") or "")[:1000],
            "source_datasource_id": state["source_datasource_id"],
            "target_datasource_id": state["target_datasource_id"],
            "source_table": str(
                response.get("source_table") or parsed.get("source_table") or ""
            ),
            "target_table": str(
                response.get("target_table") or parsed.get("target_table") or ""
            ),
            "steps": state.get("steps") or [],
            "field_mappings": normalized_mappings,
            # FR-32：质量契约由数据工程师显式声明，模型不生成
            "quality_rules": [],
        }
        return {
            "plan": plan,
            "warnings": warnings,
            "semantic_retrieval_used": semantic_used,
            "semantic_candidate_count": semantic_candidate_count,
        }

    def generate_config(state: GenerationState) -> dict[str, Any]:
        """渲染 SeaTunnel 配置候选（FR-13）。

        若因方案字段映射/算子问题导致渲染失败，先捕获为 ``render_error``，
        交由下游 ``verify_plan_and_config`` 触发反思修复；若耗尽修复上限后仍无法渲染，
        由校验节点抛出 ``ModelOutputInvalid`` 收敛整次生成为失败。
        """
        try:
            config = render_seatunnel_config(
                plan=state["plan"],
                source=EndpointContext(**state["source_meta"]),
                target=EndpointContext(**state["target_meta"]),
                run_id=state["run_id"],
            )
            return {"config": config, "render_error": ""}
        except ModelOutputInvalid as exc:
            logger.info("配置渲染失败，等待门禁自检反思修复：%s", exc.message)
            return {"config": "", "render_error": exc.message}

    def verify_plan_and_config(state: GenerationState) -> dict[str, Any]:
        """确定性静态门禁 Dry-Run（M5 复用）。

        绝不让 LLM 充当裁判：始终由 ``gate.run_gate`` 给出确定性结论，
        LLM 只消费失败明细做局部修正。
        """
        source = EndpointContext(**state["source_meta"])
        target = EndpointContext(**state["target_meta"])
        plan = state["plan"]
        config_text = state.get("config") or ""
        render_error = state.get("render_error") or ""

        report = run_gate(
            plan=plan,
            config=config_text,
            source=source,
            target=target,
            strict=False,
        )
        report_dict = report.to_dict()

        if render_error:
            report_dict["checks"].insert(
                0,
                {
                    "name": "配置渲染",
                    "status": CheckStatus.FAILED.value,
                    "message": render_error,
                    "details": [render_error],
                },
            )
            report_dict["passed"] = False
            report_dict["summary"]["failed"] = int(report_dict["summary"]["failed"]) + 1

        attempts = int(state.get("repair_attempts") or 0)
        warnings = list(state.get("warnings") or [])

        # 若目标端已完成探查但方案指向的目标表在目标库中并不存在，LLM 改写 JSON 无法凭空建表：
        # 直接短路跳过反思修复（防超时），并给出明确可操作提示。
        target_table = str((state.get("plan") or {}).get("target_table") or "").strip()
        target_existing_tables = [t for t in target.table_names if t]
        missing_target_table = bool(
            not report_dict["passed"]
            and not render_error
            and target_existing_tables
            and (not target_table or target_table not in target_existing_tables)
        )
        if missing_target_table:
            preview = "、".join(target_existing_tables[:8])
            if len(target_existing_tables) > 8:
                preview += f" 等共 {len(target_existing_tables)} 张表"
            msg = (
                f"目标表「{target_table or '(未指定)'}」在目标数据源中尚未真实存在"
                f"（当前已探查表：{preview}）。受管迁移要求目标表已在目标库真实存在"
                "（用于 Schema 对齐校验与影子表原子发布），请先在目标库建表并重新执行"
                "「元数据探查」，或改选上述已存在的目标表。"
            )
            if msg not in warnings:
                warnings.append(msg)
            return {
                "gate_report": report_dict,
                "warnings": warnings,
                "repair_attempts": max_repair_attempts,
            }

        if not report_dict["passed"] and attempts >= max_repair_attempts:
            if render_error:
                # 兜底硬约束：Plan 虽产出但 Config 最终仍无法渲染，整次 Generate 必须算失败。
                raise ModelOutputInvalid(render_error)
            failed_names = "、".join(
                str(item.get("name") or "")
                for item in report_dict["checks"]
                if item.get("status") == CheckStatus.FAILED.value
            )
            if max_repair_attempts > 0:
                warnings.append(
                    f"自动门禁自检修复已达上限（{max_repair_attempts} 轮），"
                    f"以下检查仍未通过，请人工复核：{failed_names}"
                )

        return {"gate_report": report_dict, "warnings": warnings}

    def reflect_and_repair(state: GenerationState) -> dict[str, Any]:
        """反思并局部修复未通过门禁的方案（P0 Reflection Loop）。"""
        attempt = int(state.get("repair_attempts") or 0) + 1
        gate_report = state.get("gate_report") or {}
        failed_checks = [
            {
                "name": item.get("name"),
                "message": item.get("message"),
                "details": item.get("details") or [],
            }
            for item in (gate_report.get("checks") or [])
            if item.get("status") == CheckStatus.FAILED.value
        ]

        plan = dict(state["plan"])
        warnings = list(state.get("warnings") or [])
        try:
            response = llm.complete_json(
                build_repair_messages(
                    requirement=state["requirement"],
                    plan=plan,
                    failed_checks=failed_checks,
                    source_context=state["source_context"],
                    target_context=state["target_context"],
                    attempt=attempt,
                )
            )
        except AppError as exc:
            # 反思修复属于尽力增强：超时或模型异常时降级保底，保留上游已产出的方案与门禁报告
            logger.warning("第 %d 轮自动反思修复失败，已降级保留原方案：%s", attempt, exc.message)
            warnings.append(
                f"第 {attempt} 轮自动反思修复未完成（{exc.message}），"
                "已保留当前方案与门禁报告供人工复核。"
            )
            return {
                "repair_attempts": max_repair_attempts,
                "warnings": warnings,
            }

        repair_summary = str(response.get("repair_summary") or "").strip()[:300]

        # 1) 算子链修复：同样受 M4 注册表硬边界保护，禁止通过修复循环引入未注册算子。
        if "steps" in response:
            candidate_steps = _normalize_steps(response.get("steps"))
            unknown = [
                step["operator_id"]
                for step in candidate_steps
                if get_operator(step["operator_id"]) is None
            ]
            if candidate_steps and not unknown:
                plan["steps"] = candidate_steps
            elif unknown:
                logger.warning("反思修复包含未注册算子，已拦截：%s", unknown)
                joined = "、".join(unknown)
                warnings.append(f"第 {attempt} 轮自动修复包含未注册算子（{joined}），已拦截")

        # 2) 表名与字段映射修复：保持数据源绑定与 quality_rules=[] 不可被模型篡改。
        if isinstance(response.get("source_table"), str) and response["source_table"].strip():
            plan["source_table"] = response["source_table"].strip()
        if isinstance(response.get("target_table"), str) and response["target_table"].strip():
            plan["target_table"] = response["target_table"].strip()
        if "field_mappings" in response:
            plan["field_mappings"] = _normalize_mappings(response.get("field_mappings"))

        plan["source_datasource_id"] = state["source_datasource_id"]
        plan["target_datasource_id"] = state["target_datasource_id"]
        plan["quality_rules"] = []

        history = list(state.get("repair_history") or [])
        history.append(
            {
                "attempt": attempt,
                "failed_checks": failed_checks,
                "repair_summary": repair_summary,
            }
        )

        return {
            "plan": plan,
            "steps": plan.get("steps") or [],
            "repair_attempts": attempt,
            "repair_history": history,
            "warnings": warnings,
        }

    def route_after_parse(state: GenerationState) -> str:
        return "clarify" if state.get("pending_questions") else "match"

    def route_after_match(state: GenerationState) -> str:
        return "continue" if state.get("supported") else "stop"

    def route_after_verify(state: GenerationState) -> str:
        report = state.get("gate_report") or {}
        if report.get("passed"):
            return "done"
        if int(state.get("repair_attempts") or 0) < max_repair_attempts:
            return "repair"
        return "done"

    graph = StateGraph(GenerationState)
    # 节点只返回增量字段，由 LangGraph 合并进共享状态并交给 checkpointer 持久化。
    graph.add_node("parse_requirement", parse_requirement)
    graph.add_node("ask_clarification", ask_clarification)
    graph.add_node("match_operators", match_operators)
    graph.add_node("generate_plan", generate_plan)
    graph.add_node("generate_config", generate_config)
    graph.add_node("verify_plan_and_config", verify_plan_and_config)
    graph.add_node("reflect_and_repair", reflect_and_repair)

    graph.add_edge(START, "parse_requirement")
    graph.add_conditional_edges(
        "parse_requirement",
        route_after_parse,
        {"clarify": "ask_clarification", "match": "match_operators"},
    )
    # 补充信息后回到解析节点重新理解需求（可能引发新一轮提问）
    graph.add_edge("ask_clarification", "parse_requirement")
    graph.add_conditional_edges(
        "match_operators",
        route_after_match,
        {"continue": "generate_plan", "stop": END},
    )
    graph.add_edge("generate_plan", "generate_config")
    graph.add_edge("generate_config", "verify_plan_and_config")
    graph.add_conditional_edges(
        "verify_plan_and_config",
        route_after_verify,
        {"repair": "reflect_and_repair", "done": END},
    )
    graph.add_edge("reflect_and_repair", "generate_config")

    return graph.compile(checkpointer=checkpointer)


# --------------------------------------------------------------------------
# 断点存储
# --------------------------------------------------------------------------


@contextmanager
def postgres_checkpointer():
    """PostgresSaver 上下文（生产形态）。

    LangGraph 自管自己的 checkpoint 表，不走 Alembic；
    ``setup()`` 是幂等的，重复调用安全。

    ⚠ 每次调用都会新建连接池。接口层应使用 :func:`get_checkpointer` 复用单例。
    """
    from langgraph.checkpoint.postgres import PostgresSaver

    with PostgresSaver.from_conn_string(settings.langgraph_dsn) as saver:
        saver.setup()
        yield saver


_checkpointer: Any = None
_checkpointer_lock = threading.Lock()


def get_checkpointer() -> Any:
    """进程级单例的 PostgresSaver（内部维持连接池）。

    LangGraph 把断点写进自己管理的表；``setup()`` 幂等，只做一次。
    """
    global _checkpointer
    if _checkpointer is None:
        with _checkpointer_lock:
            if _checkpointer is None:
                from langgraph.checkpoint.postgres import PostgresSaver
                from psycopg.rows import dict_row
                from psycopg_pool import ConnectionPool

                # 两个 kwargs 都是必需的：
                #   autocommit —— setup() 会执行 CREATE INDEX CONCURRENTLY，
                #     该语句不允许出现在事务块内，默认的 autocommit=False 必然报错；
                #   dict_row —— langgraph 读取 checkpoint 时按列名取值。
                pool = ConnectionPool(
                    conninfo=settings.langgraph_dsn,
                    max_size=5,
                    open=True,
                    kwargs={"autocommit": True, "row_factory": dict_row},
                )
                saver = PostgresSaver(pool)
                saver.setup()
                _checkpointer = saver
    return _checkpointer


def build_initial_state(
    *,
    run_id: str,
    requirement: str,
    source: EndpointContext,
    target: EndpointContext,
    analysis_evidence_text: str = "",
) -> GenerationState:
    """组装入图状态 —— 把 dataclass 摊平成 JSON 可序列化的 dict。"""
    return {
        "run_id": run_id,
        "requirement": requirement,
        "source_datasource_id": source.datasource_id,
        "target_datasource_id": target.datasource_id,
        "source_context": source.to_prompt_text(),
        "target_context": target.to_prompt_text(),
        "source_meta": {
            "datasource_id": source.datasource_id,
            "profile_id": source.profile_id,
            "name": source.name,
            "type": source.type,
            "config": source.config,
            "tables": source.tables,
        },
        "target_meta": {
            "datasource_id": target.datasource_id,
            "profile_id": target.profile_id,
            "name": target.name,
            "type": target.type,
            "config": target.config,
            "tables": target.tables,
        },
        "clarifications": {},
        "warnings": [],
        "supported": True,
        "render_error": "",
        "repair_attempts": 0,
        "repair_history": [],
        "tool_trace": [],
        "analysis_evidence_text": analysis_evidence_text,
    }
