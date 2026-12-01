import os
from uuid import uuid4

import pytest

from nexus.messaging.messages import decode_job_message
from nexus.messaging.sqs import (
    SQSJobQueue,
    create_local_sqs_client,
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
