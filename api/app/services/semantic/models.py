"""ETLA 统一元数据模型与多信号映射候选契约（P0）。"""

import hashlib
import json
from typing import Literal

from pydantic import BaseModel, Field

SensitivityTag = Literal["L1", "L2", "L3", "L4"]
ColumnRole = Literal["primary_key", "foreign_key", "dimension", "measure", "attribute"]
ConfidenceTier = Literal["high", "medium", "low"]


class MetadataScope(BaseModel):
    """四维隔离作用域：服务端强注入，禁止由模型或外部查询随意篡改。"""

    tenant_id: str = Field(min_length=1, max_length=64)
    project_id: str = Field(min_length=1, max_length=64)
    datasource_id: str = Field(min_length=1, max_length=64)
    datasource_name: str = Field(default="", max_length=128)
    profile_id: str = Field(min_length=1, max_length=64)
    engine: str = Field(default="unknown", max_length=32)


class ColumnOverlay(BaseModel):
    """兼容 Data-Agent YAML 格式的字段语义增强定义。"""

    name: str = Field(min_length=1, max_length=128)
    role: str | None = Field(default=None, max_length=32)
    description: str = Field(default="", max_length=500)
    alias: list[str] = Field(default_factory=list)
    # 对应 Data-Agent 的 sync 开关；仅 L1/L2 低基数列生效，L3/L4 强制忽略
    sync: bool = False


class TableOverlay(BaseModel):
    """兼容 Data-Agent YAML 格式的表语义增强定义。"""

    name: str = Field(min_length=1, max_length=128)
    role: str | None = Field(default=None, max_length=32)
    description: str = Field(default="", max_length=500)
    columns: list[ColumnOverlay] = Field(default_factory=list)


class MetricOverlay(BaseModel):
    """业务指标定义（供 Analysis 问数与语义召回使用）。"""

    name: str = Field(min_length=1, max_length=128)
    description: str = Field(default="", max_length=500)
    relevant_columns: list[str] = Field(default_factory=list)
    alias: list[str] = Field(default_factory=list)


class SemanticOverlay(BaseModel):
    """项目级可选语义词典（YAML 导入 / API 维护 / 审批回流）。"""

    tables: list[TableOverlay] = Field(default_factory=list)
    metrics: list[MetricOverlay] = Field(default_factory=list)


class UnifiedColumnDoc(BaseModel):
    """物理真值 + 语义 Overlay 合并后的统一列知识文档。"""

    scope: MetadataScope
    table_name: str
    column_name: str
    physical_type: str
    nullable: bool = True
    sensitivity_level: SensitivityTag = "L2"
    sensitivity_category: str | None = None
    role: str | None = None
    description: str = ""
    aliases: list[str] = Field(default_factory=list)
    # 仅 L1/L2 低基数安全枚举列允许填充；L3/L4 强制为空列表
    safe_enum_values: list[str] = Field(default_factory=list)
    content_hash: str = ""

    def compute_content_hash(self) -> str:
        material = json.dumps(
            {
                "table_name": self.table_name,
                "column_name": self.column_name,
                "physical_type": self.physical_type,
                "nullable": self.nullable,
                "sensitivity_level": self.sensitivity_level,
                "role": self.role,
                "description": self.description,
                "aliases": sorted(set(self.aliases)),
                "safe_enum_values": sorted(set(self.safe_enum_values)),
            },
            sort_keys=True,
            ensure_ascii=False,
        )
        return hashlib.sha256(material.encode("utf-8")).hexdigest()

    def facets(self) -> list[tuple[str, str]]:
        """展开为多 Facet 向量文本（name / description / alias），继承 Data-Agent 思路。"""
        items: list[tuple[str, str]] = [("name", self.column_name)]
        if self.description.strip():
            items.append(("description", self.description.strip()))
        for idx, alias in enumerate(self.aliases):
            cleaned = alias.strip()
            if cleaned:
                items.append((f"alias_{idx}", cleaned))
        return items


class MappingCandidate(BaseModel):
    """单个目标字段的候选打分与证据。"""

    target_field: str
    target_type: str
    target_sensitivity: str
    score: float = Field(ge=0.0, le=1.0)
    confidence_tier: ConfidenceTier
    recommended_transform: str | None = None
    type_compatible: bool = True
    sensitivity_aligned: bool = True
    evidence: list[str] = Field(default_factory=list)


class SourceColumnCandidates(BaseModel):
    """单个源字段对应的 Top-K 目标候选集合。"""

    source_field: str
    source_type: str
    source_sensitivity: str
    exact_locked: bool = False
    candidates: list[MappingCandidate] = Field(default_factory=list)


class MappingCandidateMatrix(BaseModel):
    """整张源表到目标表的字段映射候选矩阵（注入 generate_plan Prompt）。"""

    source_table: str
    target_table: str
    degraded: bool = False
    degraded_reason: str | None = None
    columns: list[SourceColumnCandidates] = Field(default_factory=list)

    def to_prompt_text(self) -> str:
        if not self.columns:
            return ""
        lines = [
            f"【语义与多信号字段映射候选参考（{self.source_table} -> {self.target_table}）】",
            "说明：以下候选由确定性规则与语义知识库预检生成，仅供裁决参考；"
            "若所有候选置信度均低或语义不符，请放入 unmapped_source_fields，切勿硬凑。",
        ]
        for col in self.columns:
            if col.exact_locked and col.candidates:
                top = col.candidates[0]
                lines.append(
                    f"- {col.source_field} ({col.source_type}, {col.source_sensitivity}) "
                    f"=> [高置信同名对齐] {top.target_field} ({top.target_type})"
                )
                continue
            if not col.candidates:
                lines.append(
                    f"- {col.source_field} ({col.source_type}, {col.source_sensitivity}) "
                    "=> 无高置信候选（建议人工确认或留空）"
                )
                continue
            cand_parts = []
            for cand in col.candidates:
                tx = (
                    f", 建议转换={cand.recommended_transform}"
                    if cand.recommended_transform
                    else ""
                )
                ev = "; ".join(cand.evidence[:3])
                cand_parts.append(
                    f"{cand.target_field}[{cand.confidence_tier} {cand.score:.2f}{tx}] ({ev})"
                )
            lines.append(
                f"- {col.source_field} ({col.source_type}, {col.source_sensitivity}) "
                f"=> 候选: {' | '.join(cand_parts)}"
            )
        return "\n".join(lines)
