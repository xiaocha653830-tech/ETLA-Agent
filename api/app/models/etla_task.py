"""ETLA Unified Orchestrator 任务状态与跨引擎编排记录模型（ETLA P1）。"""

from __future__ import annotations

import enum
import uuid

from sqlalchemy import Enum, ForeignKey, Index, String, Text, Uuid
from sqlalchemy.orm import Mapped, mapped_column

from app.db.base import Base, TimestampMixin
from app.db.types import JsonColumn


class EtlaTaskMode(enum.StrEnum):
    AUTO = "auto"
    ANALYSIS = "analysis"
    MIGRATION = "migration"
    HYBRID = "hybrid"


class EtlaTaskStatus(enum.StrEnum):
    CREATED = "created"
    ANALYZING_SOURCE = "analyzing_source"
    AWAITING_CONFIRMATION = "awaiting_confirmation"
    PLANNING_MIGRATION = "planning_migration"
    AWAITING_APPROVAL = "awaiting_approval"
    AWAITING_EXECUTION = "awaiting_execution"
    EXECUTING_MIGRATION = "executing_migration"
    RECONCILING_TARGET = "reconciling_target"
    SUCCEEDED = "succeeded"
    REJECTED = "rejected"
    FAILED = "failed"


class EtlaTask(Base, TimestampMixin):
    """Unified Orchestrator 持久化任务：串联 Analysis Engine 与 ETL Engine 的可追溯状态机。"""

    __tablename__ = "etla_tasks"
    __table_args__ = (
        Index("ix_etla_tasks_project_created", "project_id", "created_at"),
        Index("ix_etla_tasks_preparation", "preparation_id"),
        Index("ix_etla_tasks_execution_run", "execution_run_id"),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    project_id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey("projects.id", ondelete="CASCADE"),
        nullable=False,
    )
    created_by: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True), ForeignKey("users.id"), nullable=False
    )
    requested_mode: Mapped[EtlaTaskMode] = mapped_column(
        Enum(
            EtlaTaskMode,
            name="etla_task_mode",
            values_callable=lambda e: [item.value for item in e],
        ),
        default=EtlaTaskMode.AUTO,
        nullable=False,
    )
    resolved_intent: Mapped[str] = mapped_column(String(32), nullable=False)
    intent_reason: Mapped[str] = mapped_column(String(500), default="", nullable=False)
    status: Mapped[EtlaTaskStatus] = mapped_column(
        Enum(
            EtlaTaskStatus,
            name="etla_task_status",
            values_callable=lambda e: [item.value for item in e],
        ),
        default=EtlaTaskStatus.CREATED,
        nullable=False,
    )

    user_prompt: Mapped[str] = mapped_column(Text, nullable=False)
    confirmed_requirement: Mapped[str | None] = mapped_column(Text, nullable=True)

    source_datasource_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey("datasources.id", ondelete="SET NULL"),
        nullable=True,
    )
    target_datasource_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey("datasources.id", ondelete="SET NULL"),
        nullable=True,
    )
    analysis_session_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey("analysis_sessions.id", ondelete="SET NULL"),
        nullable=True,
    )
    pre_analysis_query_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey("analysis_queries.id", ondelete="SET NULL"),
        nullable=True,
    )
    post_analysis_query_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey("analysis_queries.id", ondelete="SET NULL"),
        nullable=True,
    )
    pipeline_run_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey("pipeline_runs.id", ondelete="SET NULL"),
        nullable=True,
    )
    pipeline_version_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey("pipeline_versions.id", ondelete="SET NULL"),
        nullable=True,
    )
    preparation_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey("preparations.id", ondelete="SET NULL"),
        nullable=True,
    )
    execution_run_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey("execution_runs.id", ondelete="SET NULL"),
        nullable=True,
    )

    # 跨引擎传递的结构化证据与对账结果（不含明文 PII）
    analysis_evidence: Mapped[dict | None] = mapped_column(JsonColumn, nullable=True)
    reconciliation_report: Mapped[dict | None] = mapped_column(JsonColumn, nullable=True)
    step_log: Mapped[list] = mapped_column(JsonColumn, default=list, nullable=False)
    error: Mapped[str | None] = mapped_column(String(512), nullable=True)
