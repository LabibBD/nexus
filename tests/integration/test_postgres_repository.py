import os
from dataclasses import replace
from uuid import uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import IntegrityError

from nexus.db.session import build_engine, build_session_factory
from nexus.domain.jobs import Job, JobStatus, TaskType
from nexus.repositories.postgres import PostgresJobRepository


@pytest.fixture(scope="module")
def engine():
    database_url = os.environ.get("NEXUS_TEST_DATABASE_URL")

    if not database_url:
        pytest.skip("PostgreSQL test database is not configured")

    url = make_url(database_url)

    if url.database != "nexus_test":
        pytest.fail("Integration tests require the nexus_test database")

    db_engine = build_engine(database_url)

    try:
        yield db_engine
    finally:
        db_engine.dispose()


@pytest.fixture
def repository(engine):
    with engine.begin() as connection:
        connection.execute(text("TRUNCATE TABLE outbox, jobs"))

    try:
        yield PostgresJobRepository(build_session_factory(engine))
    finally:
        with engine.begin() as connection:
            connection.execute(text("TRUNCATE TABLE outbox, jobs"))


def test_add_and_retrieve_job(repository):
    job = Job.submit(TaskType.SHA256, "hello")

    repository.add(job)

    assert repository.get(job.id) == job


def test_missing_job(repository):
    assert repository.get(uuid4()) is None


def test_empty_repository(repository):
    assert repository.list_jobs(10, 0) == []


def test_pagination(repository):
    jobs = [Job.submit(TaskType.SHA256, str(i)) for i in range(5)]

    for job in reversed(jobs):
        repository.add(job)

    expected = sorted(
        jobs,
        key=lambda job: (job.created_at, job.id),
    )

    assert repository.list_jobs(2, 1) == expected[1:3]


def test_duplicate_job_rejected(repository):
    job = Job.submit(TaskType.SHA256, "hello")
    repository.add(job)

    with pytest.raises(ValueError, match="Job already exists"):
        repository.add(job.start())

    assert repository.get(job.id) == job

    second = Job.submit(TaskType.SHA256, "second")
    repository.add(second)

    assert repository.get(second.id) == second


def test_persistence_across_repository_instances(
    repository,
    engine,
):
    job = Job.submit(TaskType.SHA256, "persistent job")
    repository.add(job)

    new_repository = PostgresJobRepository(build_session_factory(engine))

    assert new_repository.get(job.id) == job


def test_database_rejects_inconsistent_state(repository):
    job = Job.submit(TaskType.SHA256, "hello")

    invalid = replace(
        job,
        status=JobStatus.SUCCEEDED,
        result=None,
    )

    with pytest.raises(IntegrityError):
        repository.add(invalid)

    assert repository.get(job.id) is None


def test_persistent_api_across_applications(
    repository,
    monkeypatch,
):
    from fastapi.testclient import TestClient

    from nexus.main import create_postgres_app

    monkeypatch.setenv(
        "NEXUS_DATABASE_URL",
        os.environ["NEXUS_TEST_DATABASE_URL"],
    )

    with TestClient(create_postgres_app()) as client:
        response = client.post(
            "/api/v1/jobs",
            json={
                "task_type": "sha256",
                "input_text": "persistent API test",
            },
        )

        assert response.status_code == 201
        created = response.json()

    with TestClient(create_postgres_app()) as client:
        response = client.get(f"/api/v1/jobs/{created['id']}")

        assert response.status_code == 200
        assert response.json() == created


def test_pending_job_creates_outbox_event(
    repository,
    engine,
):
    job = Job.submit(TaskType.SHA256, "outbox test")
    repository.add(job)

    with engine.connect() as connection:
        row = connection.execute(
            text("SELECT job_id, published_at FROM outbox WHERE job_id = :job_id"),
            {"job_id": job.id},
        ).one()

    assert row.job_id == job.id
    assert row.published_at is None


def test_outbox_failure_rolls_back_job(
    repository,
    engine,
):
    from sqlalchemy import event

    from nexus.db.models import OutboxRow

    job = Job.submit(TaskType.SHA256, "rollback test")

    def fail_insert(mapper, connection, target):
        raise RuntimeError("Simulated outbox failure")

    event.listen(
        OutboxRow,
        "before_insert",
        fail_insert,
    )

    try:
        with pytest.raises(
            RuntimeError,
            match="Simulated outbox failure",
        ):
            repository.add(job)
    finally:
        event.remove(
            OutboxRow,
            "before_insert",
            fail_insert,
        )

    assert repository.get(job.id) is None

    with engine.connect() as connection:
        count = connection.execute(text("SELECT COUNT(*) FROM outbox")).scalar_one()

    assert count == 0


def test_terminal_job_does_not_create_outbox(
    repository,
    engine,
):
    job = Job.submit(TaskType.SHA256, "hello")
    completed = job.start().succeed("result")

    repository.add(completed)

    assert repository.get(job.id) == completed

    with engine.connect() as connection:
        count = connection.execute(text("SELECT COUNT(*) FROM outbox")).scalar_one()

    assert count == 0
