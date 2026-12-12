"""执行故障诊断与恢复提案契约（v2.0 P2）。"""

import uuid
from typing import Any

from pydantic import BaseModel, Field

from app.services.recovery_agent import RecoveryProposal


class DiagnosisOut(BaseModel):
    proposal_id: uuid.UUID
    run_id: uuid.UUID
    proposal: RecoveryProposal
    # 补丁的确定性门禁预检结论；没有补丁时为空。审查人据此判断采纳后能否过冻结
    patch_gate_report: dict[str, Any] | None = None
    tool_trace: list[dict[str, Any]] = Field(default_factory=list)
    warnings: list[str] = Field(default_factory=list)


class ApplyRecoveryOut(BaseModel):
    proposal_id: uuid.UUID
    version_id: uuid.UUID
    version_no: int
    parent_version_id: uuid.UUID
    gate_report: dict[str, Any]
    already_applied: bool
