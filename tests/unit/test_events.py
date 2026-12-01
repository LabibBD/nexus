from uuid import uuid4

import pytest

from nexus.domain.events import EventType, ExecutionEvent
from nexus.repositories.dynamodb import (
    create_local_dynamodb_resource,
)


def test_event_creation():
    job_id = uuid4()

    event = ExecutionEvent.create(
        job_id,
        EventType.STARTED,
        1,
        "worker-1",
    )

    assert event.job_id == job_id
    assert event.attempt == 1
    assert event.occurred_at.tzinfo is not None

    assert event.event_id.startswith(event.occurred_at.isoformat(timespec="microseconds"))


def test_invalid_attempt():
    with pytest.raises(ValueError, match="positive"):
        ExecutionEvent.create(
            uuid4(),
            EventType.STARTED,
            0,
            "worker-1",
        )


def test_remote_dynamodb_endpoint_rejected():
    with pytest.raises(ValueError, match="Only local"):
        create_local_dynamodb_resource("https://dynamodb.us-west-2.amazonaws.com")
