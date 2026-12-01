from datetime import UTC, datetime
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.orm import Session, sessionmaker

from nexus.db.models import OutboxRow
from nexus.messaging.queue import JobQueue


class OutboxPublisher:
    def __init__(
        self,
        session_factory: sessionmaker[Session],
        queue: JobQueue,
    ) -> None:
        self._sessions = session_factory
        self._queue = queue

    def publish_one(self) -> UUID | None:
        statement = (
            select(OutboxRow)
            .where(OutboxRow.published_at.is_(None))
            .order_by(
                OutboxRow.created_at,
                OutboxRow.job_id,
            )
            .limit(1)
            .with_for_update(skip_locked=True)
        )

        with self._sessions.begin() as session:
            event = session.scalars(statement).first()

            if event is None:
                return None

            self._queue.publish(event.job_id)

            event.published_at = datetime.now(UTC)

            return event.job_id
