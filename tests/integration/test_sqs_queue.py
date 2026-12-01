import os
from uuid import uuid4

import pytest

from nexus.messaging.messages import decode_job_message
from nexus.messaging.sqs import (
    SQSJobQueue,
    create_local_sqs_client,
    ensure_job_queue,
)


@pytest.fixture
def queue():
    endpoint = os.environ.get("NEXUS_TEST_SQS_ENDPOINT_URL")

    if not endpoint:
        pytest.skip("SQS test endpoint not configured")

    client = create_local_sqs_client(endpoint)
    queue_url = None

    try:
        queue_url = client.create_queue(
            QueueName=f"nexus-test-{uuid4().hex}",
            Attributes={"VisibilityTimeout": "30"},
        )["QueueUrl"]

        yield SQSJobQueue(client, queue_url)
    finally:
        try:
            if queue_url is not None:
                client.delete_queue(QueueUrl=queue_url)
        finally:
            client.close()


def test_publish_receive_acknowledge(queue):
    job_id = uuid4()

    message_id = queue.publish(job_id)
    delivery = queue.receive(wait_seconds=2)

    assert delivery is not None
    assert delivery.message_id == message_id
    assert decode_job_message(delivery.body) == job_id

    queue.acknowledge(delivery)

    assert queue.receive(wait_seconds=1) is None


def test_empty_queue(queue):
    assert queue.receive(wait_seconds=1) is None


@pytest.mark.parametrize("existing", [False, True])
def test_poison_message_moves_to_dead_letter_queue(existing):
    from unittest.mock import Mock

    from nexus.repositories.jobs import ExecutionOutcome
    from nexus.services.worker import Worker

    endpoint = os.environ.get("NEXUS_TEST_SQS_ENDPOINT_URL")
    if not endpoint:
        pytest.skip("SQS test endpoint not configured")

    name = f"nexus-redrive-test-{uuid4().hex}"
    client = create_local_sqs_client(endpoint)

    try:
        if existing:
            client.create_queue(QueueName=name)

        source_url = ensure_job_queue(client, name, max_receives=2)
        assert ensure_job_queue(client, name, max_receives=2) == source_url
        dead_url = client.get_queue_url(QueueName=f"{name}-dlq")["QueueUrl"]

        # Use a short visibility window to observe repeated receives in this test.
        client.set_queue_attributes(
            QueueUrl=source_url, Attributes={"VisibilityTimeout": "1"}
        )
        message_id = client.send_message(QueueUrl=source_url, MessageBody="broken")[
            "MessageId"
        ]
        repository = Mock()
        worker = Worker(repository, SQSJobQueue(client, source_url))

        for _ in range(2):
            assert worker.run_once(wait_seconds=2) == ExecutionOutcome.RETRY
        assert worker.run_once(wait_seconds=2) is None

        dead = SQSJobQueue(client, dead_url)
        delivery = dead.receive(wait_seconds=2)
        assert delivery is not None
        assert delivery.body == "broken"
        assert delivery.message_id == message_id
        repository.execute_pending.assert_not_called()
    finally:
        try:
            for queue_name in (name, f"{name}-dlq"):
                try:
                    url = client.get_queue_url(QueueName=queue_name)["QueueUrl"]
                except client.exceptions.QueueDoesNotExist:
                    continue
                client.delete_queue(QueueUrl=url)
        finally:
            client.close()
