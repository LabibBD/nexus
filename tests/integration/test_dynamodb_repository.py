import os
from dataclasses import replace
from uuid import uuid4

import pytest

from nexus.domain.events import EventType, ExecutionEvent
from nexus.repositories.dynamodb import (
    DynamoDBExecutionEventRepository,
    create_local_dynamodb_resource,
    ensure_event_table,
)


@pytest.fixture
def dynamodb():
    endpoint = os.environ.get("NEXUS_TEST_DYNAMODB_ENDPOINT_URL")

    if not endpoint:
        pytest.skip("DynamoDB test endpoint not configured")

    resource = create_local_dynamodb_resource(endpoint)

    try:
        yield resource
    finally:
        resource.meta.client.close()


@pytest.fixture
def event_table(dynamodb):
    table = ensure_event_table(
        dynamodb,
        f"nexus-events-test-{uuid4().hex}",
    )

    try:
        yield table
    finally:
        table.delete()


@pytest.fixture
def repository(event_table):
    return DynamoDBExecutionEventRepository(event_table)


def test_insert_and_retrieve(repository):
    event = ExecutionEvent.create(uuid4(), EventType.STARTED, 1, "worker-1")

    assert repository.append(event) is True

    assert repository.get(event.job_id, event.event_id) == event

    assert repository.get(event.job_id, "missing-event") is None


def test_idempotent_event_replay(repository):
    event = ExecutionEvent.create(uuid4(), EventType.COMPLETED, 1, "worker-1")

    assert repository.append(event) is True
    assert repository.append(event) is False

    assert repository.list_events(event.job_id).events == (event,)


def test_conflicting_event_rejected(repository):
    event = ExecutionEvent.create(uuid4(), EventType.STARTED, 1, "worker-1")

    repository.append(event)

    conflicting = replace(event, worker_id="different-worker")

    with pytest.raises(ValueError, match="Conflicting event"):
        repository.append(conflicting)

    assert repository.get(event.job_id, event.event_id) == event


def test_ordered_partition_pagination(repository):
    job_id = uuid4()

    events = [
        ExecutionEvent.create(job_id, EventType.STARTED, 1, "worker-1"),
        ExecutionEvent.create(job_id, EventType.FAILED, 1, "worker-1"),
        ExecutionEvent.create(job_id, EventType.COMPLETED, 2, "worker-2"),
    ]

    ordered = sorted(events, key=lambda event: event.event_id)

    for event in reversed(ordered):
        repository.append(event)

    unrelated = ExecutionEvent.create(uuid4(), EventType.STARTED, 1, "worker-3")

    repository.append(unrelated)

    first = repository.list_events(job_id, limit=2)

    assert first.events == tuple(ordered[:2])
    assert first.next_cursor is not None

    second = repository.list_events(
        job_id,
        limit=2,
        cursor=first.next_cursor,
    )

    assert second.events == tuple(ordered[2:])
    assert second.next_cursor is None

    assert repository.list_events(unrelated.job_id).events == (unrelated,)


@pytest.mark.parametrize("limit", [0, 101])
def test_invalid_page_limit(repository, limit):
    with pytest.raises(ValueError, match="Limit"):
        repository.list_events(uuid4(), limit=limit)


def test_existing_table_reused(dynamodb, event_table):
    existing = ensure_event_table(dynamodb, event_table.name)

    assert existing.name == event_table.name
