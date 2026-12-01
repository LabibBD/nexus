from typing import Protocol
from uuid import UUID

from nexus.domain.events import EventPage, ExecutionEvent


class ExecutionEventRepository(Protocol):
    def append(self, event: ExecutionEvent) -> bool: ...

    def get(
        self,
        job_id: UUID,
        event_id: str,
    ) -> ExecutionEvent | None: ...

    def list_events(
        self,
        job_id: UUID,
        limit: int = 50,
        cursor: str | None = None,
    ) -> EventPage: ...
