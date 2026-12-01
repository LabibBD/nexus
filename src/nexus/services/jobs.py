from uuid import UUID

from nexus.domain.jobs import Job, TaskType
from nexus.repositories.jobs import JobRepository


class JobNotFoundError(Exception):
    """Raised when a requested job does not exist."""


class JobService:
    def __init__(self, repository: JobRepository) -> None:
        self._repository = repository

    def submit(self, task_type: TaskType, input_text: str) -> Job:
        job = Job.submit(task_type, input_text)
        self._repository.add(job)
        return job

    def get(self, job_id: UUID) -> Job:
        job = self._repository.get(job_id)

        if job is None:
            raise JobNotFoundError(f"Job not found: {job_id}")

        return job

    def list_jobs(self, limit: int, offset: int) -> list[Job]:
        return self._repository.list_jobs(limit, offset)
