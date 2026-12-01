"""Create transactional outbox.

Revision ID: 0002
Revises: 0001
"""

import sqlalchemy as sa
from alembic import op

revision = "0002"
down_revision = "0001"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "outbox",
        sa.Column("job_id", sa.Uuid(), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
        ),
        sa.Column(
            "published_at",
            sa.DateTime(timezone=True),
            nullable=True,
        ),
        sa.ForeignKeyConstraint(
            ["job_id"],
            ["jobs.id"],
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("job_id"),
    )

    op.create_index(
        "ix_outbox_publication",
        "outbox",
        ["published_at", "created_at", "job_id"],
    )

    op.execute(
        """
        INSERT INTO outbox (job_id, created_at)
        SELECT id, created_at
        FROM jobs
        WHERE status = 'pending'
        """
    )


def downgrade() -> None:
    op.drop_index(
        "ix_outbox_publication",
        table_name="outbox",
    )
    op.drop_table("outbox")
