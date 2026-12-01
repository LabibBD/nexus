from dataclasses import dataclass, replace
from datetime import UTC, datetime
from enum import StrEnum
from uuid import UUID, uuid4


class JobStatus(StrEnum):
    PENDING = "pending"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"


class TaskType(StrEnum):
    SHA256 = "sha256"


class InvalidJobTransition(Exception):
    """Raised when a job attempts an invalid state transition."""


@dataclass(frozen=True, slots=True)
class Job:
    id: UUID
    task_type: TaskType
    input_text: str
    status: JobStatus
    created_at: datetime
    updated_at: datetime
    result: str | None = None
    error: str | None = None

    @classmethod
    def submit(cls, task_type: TaskType, input_text: str) -> "Job":
        if not 1 <= len(input_text) <= 65536:
            raise ValueError("Input must contain 1 to 65536 characters")

        if "\x00" in input_text:
            raise ValueError("Input must not contain null characters")

        now = datetime.now(UTC)

        return cls(
            id=uuid4(),
            task_type=task_type,
            input_text=input_text,
            status=JobStatus.PENDING,
            created_at=now,
            updated_at=now,
        )

    def start(self) -> "Job":
        self._require_status(JobStatus.PENDING)

        return replace(
            self,
            status=JobStatus.RUNNING,
            updated_at=datetime.now(UTC),
        )

    def succeed(self, result: str) -> "Job":
        self._require_status(JobStatus.RUNNING)

        return replace(
            self,
            status=JobStatus.SUCCEEDED,
            result=result,
            updated_at=datetime.now(UTC),
        )

    def fail(self, error: str) -> "Job":
        self._require_status(JobStatus.RUNNING)

        return replace(
            self,
            status=JobStatus.FAILED,
            error=error,
            updated_at=datetime.now(UTC),
        )

    def _require_status(self, expected: JobStatus) -> None:
        if self.status != expected:
            raise InvalidJobTransition(f"Expected {expected}, received {self.status}")
