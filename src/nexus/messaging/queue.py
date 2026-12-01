from dataclasses import dataclass
from typing import Protocol
from uuid import UUID


@dataclass(frozen=True, slots=True)
class Delivery:
    message_id: str
    receipt_handle: str
    body: str


class JobQueue(Protocol):
    def publish(self, job_id: UUID) -> str: ...

    def receive(self, wait_seconds: int = 10) -> Delivery | None: ...

    def defer(self, delivery: Delivery, seconds: int) -> None: ...

    def acknowledge(self, delivery: Delivery) -> None: ...
