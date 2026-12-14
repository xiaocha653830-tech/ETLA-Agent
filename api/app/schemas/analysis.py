"""ETLA Analysis 问数接口契约（ETLA P2）。"""

import uuid
from datetime import datetime
from typing import Any

from pydantic import BaseModel, ConfigDict, Field


class CreateAnalysisSessionRequest(BaseModel):
    project_id: uuid.UUID
    datasource_id: uuid.UUID
    title: str = Field(default="新分析会话", min_length=1, max_length=200)


class AnalysisSessionOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    project_id: uuid.UUID
    datasource_id: uuid.UUID
    profile_id: uuid.UUID | None = None
    created_by: uuid.UUID
    title: str
    created_at: datetime


class RunAnalysisQueryRequest(BaseModel):
    question: str = Field(min_length=1, max_length=2000)


class AnalysisQueryOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    session_id: uuid.UUID
    project_id: uuid.UUID
    datasource_id: uuid.UUID
    profile_id: uuid.UUID | None = None
    question: str
    status: str
    generated_sql: str | None = None
    sql_sha256: str | None = None
    repair_attempts: int = 0
    row_count: int = 0
    duration_ms: int = 0
    guard_report: dict[str, Any] | None = None
    masked_columns: list[str] = Field(default_factory=list)
    stats: dict[str, Any] | None = None
    chart_spec: dict[str, Any] | None = None
    insight_summary: str | None = None
    result_columns: list[str] = Field(default_factory=list)
    result_preview: list[dict[str, Any]] = Field(default_factory=list)
    error: str | None = None
    created_at: datetime
