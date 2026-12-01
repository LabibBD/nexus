from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from uuid import UUID, uuid4


class EventType(StrEnum):
    STARTED = "started"
    COMPLETED = "completed"
    FAILED = "failed"


@dataclass(frozen=True, slots=True)
class ExecutionEvent:
    job_id: UUID
    event_id: str
    event_type: EventType
    occurred_at: datetime
    attempt: int
    worker_id: str

    @classmethod
    def create(
        cls,
        job_id: UUID,
        event_type: EventType,
        attempt: int,
        worker_id: str,
    ) -> "ExecutionEvent":
        if attempt < 1:
            raise ValueError("Attempt must be positive")

        now = datetime.now(UTC)

        return cls(
            job_id=job_id,
            event_id=f"{now.isoformat(timespec='microseconds')}#{uuid4()}",
            event_type=event_type,
            occurred_at=now,
            attempt=attempt,
            worker_id=worker_id,
        )


@dataclass(frozen=True, slots=True)
class EventPage:
    events: tuple[ExecutionEvent, ...]
    next_cursor: str | None
