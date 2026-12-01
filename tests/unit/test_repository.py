import pytest

from nexus.domain.jobs import Job, TaskType
from nexus.repositories.jobs import InMemoryJobRepository


def test_duplicate_job_rejected():
    repository = InMemoryJobRepository()
    job = Job.submit(TaskType.SHA256, "hello")

    repository.add(job)

    with pytest.raises(ValueError, match="Job already exists"):
        repository.add(job.start())

    assert repository.get(job.id) == job
