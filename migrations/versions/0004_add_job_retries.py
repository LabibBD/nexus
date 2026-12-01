"""Add persistent execution retry tracking.

Revision ID: 0004
Revises: 0003
"""

import sqlalchemy as sa
from alembic import op

revision = "0004"
down_revision = "0003"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "jobs",
        sa.Column(
            "attempt_count",
            sa.Integer(),
            nullable=False,
            server_default="0",
        ),
    )

    op.add_column(
        "jobs",
        sa.Column(
            "next_attempt_at",
            sa.DateTime(timezone=True),
            nullable=True,
        ),
    )

    op.create_check_constraint(
        "ck_jobs_attempt_count",
        "jobs",
        "attempt_count BETWEEN 0 AND 3",
    )

    op.create_check_constraint(
        "ck_jobs_retry_state",
        "jobs",
        "next_attempt_at IS NULL OR status = 'pending'",
    )


def downgrade() -> None:
    op.drop_constraint(
        "ck_jobs_retry_state",
        "jobs",
        type_="check",
    )

    op.drop_constraint(
        "ck_jobs_attempt_count",
        "jobs",
        type_="check",
    )

    op.drop_column("jobs", "next_attempt_at")
    op.drop_column("jobs", "attempt_count")
