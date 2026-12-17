"""ETLA Unified Orchestrator 统一任务上下文与跨引擎协议（ETLA P1）。"""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field


class ClassifyIntentRequest(BaseModel):
    prompt: str = Field(min_length=1, max_length=4000)


class ClassifyIntentOut(BaseModel):
    intent: Literal["analysis", "migration", "hybrid"]
    reason: str
    suggested_route: str


class CreateEtlaTaskRequest(BaseModel):
    project_id: uuid.UUID
    user_prompt: str = Field(min_length=1, max_length=4000)
    mode: Literal["auto", "analysis", "migration", "hybrid"] = "auto"
    source_datasource_id: uuid.UUID | None = None
    target_datasource_id: uuid.UUID | None = None
    analysis_question: str | None = Field(default=None, max_length=2000)


class CreateHybridFromAnalysisRequest(BaseModel):
    """复用已有成功的 AnalysisQuery 创建 Hybrid 任务（不重复执行分析）。"""

    project_id: uuid.UUID
    query_id: uuid.UUID
    target_datasource_id: uuid.UUID | None = None
    user_prompt: str | None = Field(default=None, max_length=4000)


class ConfirmHybridMigrationRequest(BaseModel):
    requirement: str | None = Field(default=None, max_length=4000)
    target_datasource_id: uuid.UUID | None = None


class ReconcileHybridTaskRequest(BaseModel):
    execution_run_id: uuid.UUID | None = None
    target_question: str | None = Field(default=None, max_length=2000)


class EtlaTaskOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    project_id: uuid.UUID
    created_by: uuid.UUID
    requested_mode: str
    resolved_intent: str
    intent_reason: str
    status: str
    user_prompt: str
    confirmed_requirement: str | None = None
    source_datasource_id: uuid.UUID | None = None
    target_datasource_id: uuid.UUID | None = None
    analysis_session_id: uuid.UUID | None = None
    pre_analysis_query_id: uuid.UUID | None = None
    post_analysis_query_id: uuid.UUID | None = None
    pipeline_run_id: uuid.UUID | None = None
    pipeline_version_id: uuid.UUID | None = None
    preparation_id: uuid.UUID | None = None
    execution_run_id: uuid.UUID | None = None
    analysis_evidence: dict[str, Any] | None = None
    reconciliation_report: dict[str, Any] | None = None
    step_log: list[dict[str, Any]] = Field(default_factory=list)
    error: str | None = None
    created_at: datetime
    updated_at: datetime
