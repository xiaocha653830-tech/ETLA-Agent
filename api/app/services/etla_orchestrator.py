"""ETLA Unified Orchestrator：确定性意图路由（migration / analysis / hybrid，ETLA P4）。

避免每次用户输入都多调一次 LLM 做路由：优先使用确定性业务词根分流，
同时在前端保留显式模式切换，保证低延迟与可预测行为。
"""

from dataclasses import dataclass
from typing import Literal

EtlaIntent = Literal["analysis", "migration", "hybrid"]

_MIGRATION_SIGNALS = (
    "同步",
    "迁移",
    "导入",
    "写入",
    "抽取",
    "清洗",
    "入仓",
    "etl",
    "seatunnel",
    "doris",
    "cdc",
    "重命名",
    "映射",
    "脱敏",
)

_ANALYSIS_SIGNALS = (
    "多少",
    "总额",
    "总计",
    "统计",
    "趋势",
    "同比",
    "环比",
    "分布",
    "排名",
    "top",
    "平均",
    "占比",
    "查询",
    "分析",
    "查看",
    "汇总",
)


@dataclass(frozen=True)
class IntentDecision:
    intent: EtlaIntent
    reason: str
    suggested_route: str


def classify_etla_intent(text: str) -> IntentDecision:
    """根据用户自然语言诉求判定进入分析引擎、迁移引擎或先分析后迁移。"""
    lower = (text or "").strip().lower()
    has_migration = any(kw in lower for kw in _MIGRATION_SIGNALS)
    has_analysis = any(kw in lower for kw in _ANALYSIS_SIGNALS)

    if has_migration and has_analysis:
        return IntentDecision(
            intent="hybrid",
            reason="同时包含数据分析与数据迁移诉求，建议先只读分析确认口径，再一键发起迁移",
            suggested_route="/analysis",
        )
    if has_migration:
        return IntentDecision(
            intent="migration",
            reason="命中数据同步/迁移/清洗诉求，路由至 ETL 迁移引擎",
            suggested_route="/studio",
        )
    return IntentDecision(
        intent="analysis",
        reason="命中只读查数/统计/趋势诉求，路由至 Analysis 智能分析引擎",
        suggested_route="/analysis",
    )
