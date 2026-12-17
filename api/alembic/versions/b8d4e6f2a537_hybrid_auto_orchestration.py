"""ETLA Hybrid 全链路自动协调：扩展 etla_task_status 与绑定 version/preparation。

Revision ID: b8d4e6f2a537
Revises: a7c3d5e1f426
"""

from collections.abc import Sequence

import sqlalchemy as sa

from alembic import op

revision: str = "b8d4e6f2a537"
down_revision: str | None = "a7c3d5e1f426"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    bind = op.get_bind()
    if bind.dialect.name == "postgresql":
        for value in ("awaiting_approval", "executing_migration", "rejected"):
            op.execute(f"ALTER TYPE etla_task_status ADD VALUE IF NOT EXISTS '{value}'")

    op.add_column("etla_tasks", sa.Column("pipeline_version_id", sa.UUID(), nullable=True))
    op.add_column("etla_tasks", sa.Column("preparation_id", sa.UUID(), nullable=True))
    op.create_foreign_key(
        "fk_etla_tasks_pipeline_version_id",
        "etla_tasks",
        "pipeline_versions",
        ["pipeline_version_id"],
        ["id"],
        ondelete="SET NULL",
    )
    op.create_foreign_key(
        "fk_etla_tasks_preparation_id",
        "etla_tasks",
        "preparations",
        ["preparation_id"],
        ["id"],
        ondelete="SET NULL",
    )
    op.create_index("ix_etla_tasks_preparation", "etla_tasks", ["preparation_id"])
    op.create_index("ix_etla_tasks_execution_run", "etla_tasks", ["execution_run_id"])


def downgrade() -> None:
    op.drop_index("ix_etla_tasks_execution_run", table_name="etla_tasks")
    op.drop_index("ix_etla_tasks_preparation", table_name="etla_tasks")
    op.drop_constraint("fk_etla_tasks_preparation_id", "etla_tasks", type_="foreignkey")
    op.drop_constraint("fk_etla_tasks_pipeline_version_id", "etla_tasks", type_="foreignkey")
    op.drop_column("etla_tasks", "preparation_id")
    op.drop_column("etla_tasks", "pipeline_version_id")
