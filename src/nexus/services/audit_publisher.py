from datetime import UTC, datetime

from sqlalchemy import select
from sqlalchemy.orm import Session, sessionmaker

from nexus.db.models import AuditOutboxRow
from nexus.domain.events import EventType, ExecutionEvent
from nexus.repositories.events import ExecutionEventRepository


class AuditPublisher:
    def __init__(
        self,
        session_factory: sessionmaker[Session],
        repository: ExecutionEventRepository,
    ) -> None:
        self._sessions = session_factory
        self._repository = repository

    def publish_one(self) -> str | None:
        statement = (
            select(AuditOutboxRow)
            .where(AuditOutboxRow.delivered_at.is_(None))
            .order_by(
                AuditOutboxRow.occurred_at,
                AuditOutboxRow.event_id,
            )
            .limit(1)
            .with_for_update(skip_locked=True)
        )

        with self._sessions.begin() as session:
            row = session.scalars(statement).first()

            if row is None:
                return None

            event = ExecutionEvent(
                job_id=row.job_id,
                event_id=row.event_id,
                event_type=EventType(row.event_type),
                occurred_at=row.occurred_at,
                attempt=row.attempt,
                worker_id=row.worker_id,
            )

            self._repository.append(event)
            row.delivered_at = datetime.now(UTC)

            return event.event_id
