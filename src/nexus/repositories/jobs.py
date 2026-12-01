from collections.abc import Callable
from datetime import datetime
from enum import StrEnum
from threading import Lock
from typing import Protocol
from uuid import UUID

from nexus.domain.jobs import Job


class JobRepository(Protocol):
    def add(self, job: Job) -> None: ...

    def get(self, job_id: UUID) -> Job | None: ...

    def list_jobs(self, limit: int, offset: int) -> list[Job]: ...


class InMemoryJobRepository:
    def __init__(self) -> None:
        self._jobs: dict[UUID, Job] = {}
        self._lock = Lock()

    def add(self, job: Job) -> None:
        with self._lock:
            if job.id in self._jobs:
                raise ValueError(f"Job already exists: {job.id}")

            self._jobs[job.id] = job

    def get(self, job_id: UUID) -> Job | None:
        with self._lock:
            return self._jobs.get(job_id)

    def list_jobs(self, limit: int, offset: int) -> list[Job]:
        with self._lock:
            jobs = list(self._jobs.values())

        jobs.sort(key=lambda job: (job.created_at, job.id))

        return jobs[offset : offset + limit]


class ExecutionOutcome(StrEnum):
    COMPLETED = "completed"
    FAILED = "failed"
    ALREADY_TERMINAL = "already_terminal"
    RETRY = "retry"


class JobExecutionRepository(Protocol):
    def get_retry_at(self, job_id: UUID) -> datetime | None: ...

    def execute_pending(
        self,
        job_id: UUID,
        execute: Callable[[Job], str],
        *,
        worker_id: str = "local-worker",
    ) -> ExecutionOutcome: ...
