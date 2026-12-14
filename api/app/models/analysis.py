"""ETLA Analysis 智能问数会话与查询记录模型（ETLA P2）。"""

import enum
import uuid

from sqlalchemy import Enum, ForeignKey, Index, Integer, String, Text, Uuid
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.db.base import Base, TimestampMixin
from app.db.types import JsonColumn


class AnalysisQueryStatus(enum.StrEnum):
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    BLOCKED = "blocked"  # 被 6 层只读 SQL 安全网关阻断
    FAILED = "failed"


class AnalysisSession(Base, TimestampMixin):
    """一次多轮问数分析会话（按项目 + 数据源隔离）。"""

    __tablename__ = "analysis_sessions"
    __table_args__ = (
        Index("ix_analysis_sessions_project_user", "project_id", "created_by", "created_at"),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    project_id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey("projects.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    datasource_id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey("datasources.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    profile_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey("metadata_profiles.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
    )
    created_by: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True), ForeignKey("users.id"), nullable=False
    )
    title: Mapped[str] = mapped_column(String(200), default="新分析会话", nullable=False)

    queries: Mapped[list["AnalysisQuery"]] = relationship(
        back_populates="session",
        cascade="all, delete-orphan",
        order_by="AnalysisQuery.created_at",
    )


class AnalysisQuery(Base, TimestampMixin):
    """单次自然语言问数记录（含 SQL、安全校验结论、脱敏预览、统计与图表 Spec）。"""

    __tablename__ = "analysis_queries"
    __table_args__ = (
        Index("ix_analysis_queries_session_created", "session_id", "created_at"),
        Index("ix_analysis_queries_project_created", "project_id", "created_at"),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    session_id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey("analysis_sessions.id", ondelete="CASCADE"),
        nullable=False,
    )
    project_id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey("projects.id", ondelete="CASCADE"),
        nullable=False,
    )
    datasource_id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey("datasources.id", ondelete="CASCADE"),
        nullable=False,
    )
    profile_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey("metadata_profiles.id", ondelete="SET NULL"),
        nullable=True,
    )
    created_by: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True), ForeignKey("users.id"), nullable=False
    )

    question: Mapped[str] = mapped_column(Text, nullable=False)
    status: Mapped[AnalysisQueryStatus] = mapped_column(
        Enum(
            AnalysisQueryStatus,
            name="analysis_query_status",
            values_callable=lambda e: [item.value for item in e],
        ),
        default=AnalysisQueryStatus.RUNNING,
        nullable=False,
    )
    generated_sql: Mapped[str | None] = mapped_column(Text, nullable=True)
    sql_sha256: Mapped[str | None] = mapped_column(String(64), nullable=True)
    repair_attempts: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    row_count: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    duration_ms: Mapped[int] = mapped_column(Integer, default=0, nullable=False)

    guard_report: Mapped[dict | None] = mapped_column(JsonColumn, nullable=True)
    masked_columns: Mapped[list] = mapped_column(JsonColumn, default=list, nullable=False)
    stats: Mapped[dict | None] = mapped_column(JsonColumn, nullable=True)
    chart_spec: Mapped[dict | None] = mapped_column(JsonColumn, nullable=True)
    insight_summary: Mapped[str | None] = mapped_column(Text, nullable=True)
    result_columns: Mapped[list] = mapped_column(JsonColumn, default=list, nullable=False)
    # 仅存脱敏后限幅预览行，绝不落明文 PII
    result_preview: Mapped[list] = mapped_column(JsonColumn, default=list, nullable=False)
    error: Mapped[str | None] = mapped_column(String(512), nullable=True)

    session: Mapped[AnalysisSession] = relationship(back_populates="queries")
