"""ETLA P1：Unified Orchestrator 任务状态表。

Revision ID: a7c3d5e1f426
Revises: f6b2c4d9e315
"""

from collections.abc import Sequence

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op

revision: str = "a7c3d5e1f426"
down_revision: str | None = "f6b2c4d9e315"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "etla_tasks",
        sa.Column("id", sa.UUID(), nullable=False),
        sa.Column("project_id", sa.UUID(), nullable=False),
        sa.Column("created_by", sa.UUID(), nullable=False),
        sa.Column(
            "requested_mode",
            sa.Enum("auto", "analysis", "migration", "hybrid", name="etla_task_mode"),
            nullable=False,
        ),
        sa.Column("resolved_intent", sa.String(32), nullable=False),
        sa.Column("intent_reason", sa.String(500), nullable=False),
        sa.Column(
            "status",
            sa.Enum(
                "created",
                "analyzing_source",
                "awaiting_confirmation",
                "planning_migration",
                "awaiting_execution",
                "reconciling_target",
                "succeeded",
                "failed",
                name="etla_task_status",
            ),
            nullable=False,
        ),
        sa.Column("user_prompt", sa.Text(), nullable=False),
        sa.Column("confirmed_requirement", sa.Text(), nullable=True),
        sa.Column("source_datasource_id", sa.UUID(), nullable=True),
        sa.Column("target_datasource_id", sa.UUID(), nullable=True),
        sa.Column("analysis_session_id", sa.UUID(), nullable=True),
        sa.Column("pre_analysis_query_id", sa.UUID(), nullable=True),
        sa.Column("post_analysis_query_id", sa.UUID(), nullable=True),
        sa.Column("pipeline_run_id", sa.UUID(), nullable=True),
        sa.Column("execution_run_id", sa.UUID(), nullable=True),
        sa.Column("analysis_evidence", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column(
            "reconciliation_report", postgresql.JSONB(astext_type=sa.Text()), nullable=True
        ),
        sa.Column("step_log", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("error", sa.String(512), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(["project_id"], ["projects.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["created_by"], ["users.id"]),
        sa.ForeignKeyConstraint(["source_datasource_id"], ["datasources.id"], ondelete="SET NULL"),
        sa.ForeignKeyConstraint(["target_datasource_id"], ["datasources.id"], ondelete="SET NULL"),
        sa.ForeignKeyConstraint(
            ["analysis_session_id"], ["analysis_sessions.id"], ondelete="SET NULL"
        ),
        sa.ForeignKeyConstraint(
            ["pre_analysis_query_id"], ["analysis_queries.id"], ondelete="SET NULL"
        ),
        sa.ForeignKeyConstraint(
            ["post_analysis_query_id"], ["analysis_queries.id"], ondelete="SET NULL"
        ),
        sa.ForeignKeyConstraint(["pipeline_run_id"], ["pipeline_runs.id"], ondelete="SET NULL"),
        sa.ForeignKeyConstraint(["execution_run_id"], ["execution_runs.id"], ondelete="SET NULL"),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index(
        "ix_etla_tasks_project_created",
        "etla_tasks",
        ["project_id", "created_at"],
    )


def downgrade() -> None:
    op.drop_index("ix_etla_tasks_project_created", table_name="etla_tasks")
    op.drop_table("etla_tasks")
    sa.Enum(name="etla_task_status").drop(op.get_bind(), checkfirst=True)
    sa.Enum(name="etla_task_mode").drop(op.get_bind(), checkfirst=True)
