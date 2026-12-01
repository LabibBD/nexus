from datetime import datetime
from uuid import UUID

from sqlalchemy import (
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    Uuid,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class Base(DeclarativeBase):
    pass


class JobRow(Base):
    __tablename__ = "jobs"

    id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True),
        primary_key=True,
    )

    task_type: Mapped[str] = mapped_column(String(16), nullable=False)
    input_text: Mapped[str] = mapped_column(Text, nullable=False)
    status: Mapped[str] = mapped_column(String(16), nullable=False)

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
    )

    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
    )

    result: Mapped[str | None] = mapped_column(Text, nullable=True)
    error: Mapped[str | None] = mapped_column(Text, nullable=True)

    attempt_count: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        server_default="0",
    )

    next_attempt_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )

    __table_args__ = (
        CheckConstraint(
            "attempt_count BETWEEN 0 AND 3",
            name="ck_jobs_attempt_count",
        ),
        CheckConstraint(
            "next_attempt_at IS NULL OR status = 'pending'",
            name="ck_jobs_retry_state",
        ),
        CheckConstraint(
            "task_type IN ('sha256')",
            name="ck_jobs_task_type",
        ),
        CheckConstraint(
            "status IN ('pending', 'running', 'succeeded', 'failed')",
            name="ck_jobs_status",
        ),
        CheckConstraint(
            "char_length(input_text) BETWEEN 1 AND 65536",
            name="ck_jobs_input_length",
        ),
        CheckConstraint(
            "(status = 'succeeded') = (result IS NOT NULL)",
            name="ck_jobs_result",
        ),
        CheckConstraint(
            "(status = 'failed') = (error IS NOT NULL)",
            name="ck_jobs_error",
        ),
        Index("ix_jobs_created_at_id", "created_at", "id"),
    )


class OutboxRow(Base):
    __tablename__ = "outbox"

    job_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey("jobs.id", ondelete="CASCADE"),
        primary_key=True,
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
    )

    published_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )

    __table_args__ = (
        Index(
            "ix_outbox_publication",
            "published_at",
            "created_at",
            "job_id",
        ),
    )


class AuditOutboxRow(Base):
    __tablename__ = "audit_outbox"

    job_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey("jobs.id", ondelete="CASCADE"),
        primary_key=True,
    )
    event_id: Mapped[str] = mapped_column(
        Text,
        primary_key=True,
    )
    event_type: Mapped[str] = mapped_column(
        String(16),
        nullable=False,
    )
    occurred_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
    )
    attempt: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
    )
    worker_id: Mapped[str] = mapped_column(
        Text,
        nullable=False,
    )
    delivered_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )

    __table_args__ = (
        CheckConstraint(
            "event_type IN ('started', 'completed', 'failed')",
            name="ck_audit_outbox_event_type",
        ),
        CheckConstraint(
            "attempt >= 1",
            name="ck_audit_outbox_attempt",
        ),
        Index(
            "ix_audit_outbox_delivery",
            "delivered_at",
            "occurred_at",
            "event_id",
        ),
    )
