import json
from typing import Any
from uuid import UUID

import boto3
from botocore.config import Config

from nexus.messaging.messages import encode_job_message
from nexus.messaging.queue import Delivery


def create_local_sqs_client(endpoint_url: str) -> Any:
    if endpoint_url not in {
        "http://sqs:9324",
        "http://127.0.0.1:9324",
        "http://localhost:9324",
    }:
        raise ValueError("Only local SQS endpoints are supported")

    return boto3.client(
        "sqs",
        endpoint_url=endpoint_url,
        region_name="us-west-2",
        aws_access_key_id="local",
        aws_secret_access_key="local",
        config=Config(
            connect_timeout=3,
            read_timeout=25,
            retries={
                "mode": "standard",
                "total_max_attempts": 3,
            },
            proxies={},
        ),
    )


def ensure_job_queue(
    client: Any,
    queue_name: str,
    *,
    max_receives: int = 8,
) -> str:
    dead_letter_url = client.create_queue(QueueName=f"{queue_name}-dlq")["QueueUrl"]
    dead_letter_arn = client.get_queue_attributes(
        QueueUrl=dead_letter_url,
        AttributeNames=["QueueArn"],
    )["Attributes"]["QueueArn"]
    attributes = {
        "VisibilityTimeout": "30",
        "RedrivePolicy": json.dumps(
            {"deadLetterTargetArn": dead_letter_arn, "maxReceiveCount": max_receives}
        ),
    }

    try:
        queue_url = client.get_queue_url(QueueName=queue_name)["QueueUrl"]
    except client.exceptions.QueueDoesNotExist:
        return client.create_queue(QueueName=queue_name, Attributes=attributes)["QueueUrl"]

    client.set_queue_attributes(QueueUrl=queue_url, Attributes=attributes)
    return queue_url


class SQSJobQueue:
    def __init__(self, client: Any, queue_url: str) -> None:
        self._client = client
        self._queue_url = queue_url

    def publish(self, job_id: UUID) -> str:
        response = self._client.send_message(
            QueueUrl=self._queue_url,
            MessageBody=encode_job_message(job_id),
        )
        return response["MessageId"]

    def receive(self, wait_seconds: int = 10) -> Delivery | None:
        response = self._client.receive_message(
            QueueUrl=self._queue_url,
            MaxNumberOfMessages=1,
            WaitTimeSeconds=wait_seconds,
        )

        messages = response.get("Messages", [])

        if not messages:
            return None

        message = messages[0]

        return Delivery(
            message_id=message["MessageId"],
            receipt_handle=message["ReceiptHandle"],
            body=message["Body"],
        )

    def defer(self, delivery: Delivery, seconds: int) -> None:
        self._client.change_message_visibility(
            QueueUrl=self._queue_url,
            ReceiptHandle=delivery.receipt_handle,
            VisibilityTimeout=seconds,
        )

    def acknowledge(self, delivery: Delivery) -> None:
        self._client.delete_message(
            QueueUrl=self._queue_url,
            ReceiptHandle=delivery.receipt_handle,
        )
