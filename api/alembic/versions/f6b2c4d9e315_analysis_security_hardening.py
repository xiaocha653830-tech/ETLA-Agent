"""ETLA P0：Analysis 安全边界加固（独立只读凭据 + 会话绑定 MetadataProfile）。

Revision ID: f6b2c4d9e315
Revises: e5a1f3b8c204
"""

from collections.abc import Sequence

import sqlalchemy as sa

from alembic import op

revision: str = "f6b2c4d9e315"
down_revision: str | None = "e5a1f3b8c204"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column(
        "datasources",
        sa.Column("readonly_credential_ref", sa.String(255), nullable=True),
    )
    op.add_column(
        "datasources",
        sa.Column("readonly_credential_fingerprint", sa.String(32), nullable=True),
    )
    op.add_column(
        "analysis_sessions",
        sa.Column("profile_id", sa.UUID(), nullable=True),
    )
    op.create_index(
        "ix_analysis_sessions_profile_id",
        "analysis_sessions",
        ["profile_id"],
    )
    op.create_foreign_key(
        "fk_analysis_sessions_profile_id",
        "analysis_sessions",
        "metadata_profiles",
        ["profile_id"],
        ["id"],
        ondelete="SET NULL",
    )


def downgrade() -> None:
    op.drop_constraint(
        "fk_analysis_sessions_profile_id",
        "analysis_sessions",
        type_="foreignkey",
    )
    op.drop_index("ix_analysis_sessions_profile_id", table_name="analysis_sessions")
    op.drop_column("analysis_sessions", "profile_id")
    op.drop_column("datasources", "readonly_credential_fingerprint")
    op.drop_column("datasources", "readonly_credential_ref")
