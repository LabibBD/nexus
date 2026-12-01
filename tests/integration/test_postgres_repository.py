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
        connection.execute(text("TRUNCATE TABLE jobs"))

    try:
        yield PostgresJobRepository(build_session_factory(engine))
    finally:
        with engine.begin() as connection:
            connection.execute(text("TRUNCATE TABLE jobs"))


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
