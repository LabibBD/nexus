from dataclasses import FrozenInstanceError

import pytest

from nexus.domain.jobs import (
    InvalidJobTransition,
    Job,
    JobStatus,
    TaskType,
)


def test_submit_job() -> None:
    job = Job.submit(TaskType.SHA256, "hello")

    assert job.status == JobStatus.PENDING
    assert job.result is None
    assert job.error is None
    assert job.created_at == job.updated_at


def test_unique_job_identifiers() -> None:
    first = Job.submit(TaskType.SHA256, "hello")
    second = Job.submit(TaskType.SHA256, "hello")

    assert first.id != second.id


def test_start_job() -> None:
    pending = Job.submit(TaskType.SHA256, "hello")
    running = pending.start()

    assert running.status == JobStatus.RUNNING
    assert pending.status == JobStatus.PENDING
    assert running.id == pending.id
    assert running.updated_at >= pending.updated_at


def test_successful_job() -> None:
    job = Job.submit(TaskType.SHA256, "hello").start()
    completed = job.succeed("example-result")

    assert completed.status == JobStatus.SUCCEEDED
    assert completed.result == "example-result"
    assert completed.error is None


def test_failed_job() -> None:
    job = Job.submit(TaskType.SHA256, "hello").start()
    failed = job.fail("Execution failed")

    assert failed.status == JobStatus.FAILED
    assert failed.error == "Execution failed"
    assert failed.result is None


def test_pending_job_cannot_succeed() -> None:
    job = Job.submit(TaskType.SHA256, "hello")

    with pytest.raises(InvalidJobTransition):
        job.succeed("result")


def test_pending_job_cannot_fail() -> None:
    job = Job.submit(TaskType.SHA256, "hello")

    with pytest.raises(InvalidJobTransition):
        job.fail("error")


def test_running_job_cannot_restart() -> None:
    job = Job.submit(TaskType.SHA256, "hello").start()

    with pytest.raises(InvalidJobTransition):
        job.start()


def test_completed_job_cannot_restart() -> None:
    job = Job.submit(TaskType.SHA256, "hello")
    completed = job.start().succeed("result")

    with pytest.raises(InvalidJobTransition):
        completed.start()


def test_failed_job_cannot_restart() -> None:
    job = Job.submit(TaskType.SHA256, "hello")
    failed = job.start().fail("error")

    with pytest.raises(InvalidJobTransition):
        failed.start()


@pytest.mark.parametrize("input_text", ["", "x" * 65537])
def test_invalid_input(input_text: str) -> None:
    with pytest.raises(ValueError):
        Job.submit(TaskType.SHA256, input_text)


def test_job_is_immutable() -> None:
    job = Job.submit(TaskType.SHA256, "hello")

    with pytest.raises(FrozenInstanceError):
        job.status = JobStatus.RUNNING


def test_null_character_rejected():
    with pytest.raises(ValueError, match="null characters"):
        Job.submit(TaskType.SHA256, "hello\x00world")
