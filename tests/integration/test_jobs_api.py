from uuid import uuid4

import pytest
from fastapi.testclient import TestClient

from nexus.main import create_app


@pytest.fixture
def client():
    with TestClient(create_app()) as test_client:
        yield test_client


def submit_job(client, input_text="hello"):
    return client.post(
        "/api/v1/jobs",
        json={
            "task_type": "sha256",
            "input_text": input_text,
        },
    )


def test_submit_job(client):
    response = submit_job(client)

    assert response.status_code == 201

    data = response.json()
    assert data["status"] == "pending"
    assert data["task_type"] == "sha256"
    assert data["result"] is None
    assert data["error"] is None
    assert "id" in data


def test_get_job(client):
    created = submit_job(client).json()

    response = client.get(f"/api/v1/jobs/{created['id']}")

    assert response.status_code == 200
    assert response.json() == created


def test_unknown_job(client):
    response = client.get(f"/api/v1/jobs/{uuid4()}")

    assert response.status_code == 404


@pytest.mark.parametrize(
    "payload",
    [
        {"task_type": "sha256", "input_text": ""},
        {"task_type": "unknown", "input_text": "hello"},
        {"task_type": "sha256", "input_text": "x" * 65537},
        {"task_type": "sha256"},
    ],
)
def test_invalid_job_submission(client, payload):
    response = client.post("/api/v1/jobs", json=payload)

    assert response.status_code == 422


def test_invalid_uuid(client):
    response = client.get("/api/v1/jobs/invalid-uuid")

    assert response.status_code == 422


def test_empty_job_list(client):
    response = client.get("/api/v1/jobs")

    assert response.status_code == 200
    assert response.json() == []


def test_list_jobs(client):
    first = submit_job(client, "first").json()
    second = submit_job(client, "second").json()

    response = client.get("/api/v1/jobs")

    assert response.status_code == 200
    assert response.json() == [first, second]


def test_pagination(client):
    jobs = [submit_job(client, str(i)).json() for i in range(5)]

    response = client.get("/api/v1/jobs?limit=2&offset=1")

    assert response.status_code == 200
    assert response.json() == jobs[1:3]


@pytest.mark.parametrize(
    "query",
    ["limit=0", "limit=101", "offset=-1"],
)
def test_invalid_pagination(client, query):
    response = client.get(f"/api/v1/jobs?{query}")

    assert response.status_code == 422


def test_application_isolation(client):
    submit_job(client)

    with TestClient(create_app()) as other_client:
        response = other_client.get("/api/v1/jobs")

    assert response.json() == []


def test_injected_repository():
    from nexus.repositories.jobs import InMemoryJobRepository

    repository = InMemoryJobRepository()

    with TestClient(create_app(repository=repository)) as client:
        created = submit_job(client).json()

    assert len(repository.list_jobs(limit=10, offset=0)) == 1
    assert str(repository.list_jobs(10, 0)[0].id) == created["id"]


def test_unknown_payload_field(client):
    response = client.post(
        "/api/v1/jobs",
        json={
            "task_type": "sha256",
            "input_text": "hello",
            "unexpected": True,
        },
    )

    assert response.status_code == 422


def test_null_character_rejected(client):
    response = submit_job(client, "hello\x00world")

    assert response.status_code == 422
