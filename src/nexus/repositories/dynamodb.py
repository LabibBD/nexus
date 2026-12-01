from datetime import datetime
from typing import Any
from uuid import UUID

import boto3
from boto3.dynamodb.conditions import Key
from botocore.config import Config
from botocore.exceptions import ClientError

from nexus.domain.events import EventPage, EventType, ExecutionEvent


def create_local_dynamodb_resource(endpoint_url: str) -> Any:
    if endpoint_url not in {
        "http://dynamodb:8000",
        "http://127.0.0.1:8000",
        "http://localhost:8000",
    }:
        raise ValueError("Only local DynamoDB endpoints are supported")

    return boto3.resource(
        "dynamodb",
        endpoint_url=endpoint_url,
        region_name="us-west-2",
        aws_access_key_id="local",
        aws_secret_access_key="local",
        config=Config(
            connect_timeout=3,
            read_timeout=5,
            retries={
                "mode": "standard",
                "total_max_attempts": 3,
            },
            proxies={},
        ),
    )


def ensure_event_table(resource: Any, name: str) -> Any:
    try:
        resource.create_table(
            TableName=name,
            KeySchema=[
                {"AttributeName": "job_id", "KeyType": "HASH"},
                {"AttributeName": "event_id", "KeyType": "RANGE"},
            ],
            AttributeDefinitions=[
                {"AttributeName": "job_id", "AttributeType": "S"},
                {"AttributeName": "event_id", "AttributeType": "S"},
            ],
            BillingMode="PAY_PER_REQUEST",
        )
    except ClientError as exc:
        if exc.response["Error"]["Code"] != "ResourceInUseException":
            raise

    table = resource.Table(name)

    table.wait_until_exists(WaiterConfig={"Delay": 1, "MaxAttempts": 30})

    return table


class DynamoDBExecutionEventRepository:
    def __init__(self, table: Any) -> None:
        self._table = table

    @staticmethod
    def _to_item(event: ExecutionEvent) -> dict:
        return {
            "job_id": str(event.job_id),
            "event_id": event.event_id,
            "event_type": event.event_type.value,
            "occurred_at": event.occurred_at.isoformat(),
            "attempt": event.attempt,
            "worker_id": event.worker_id,
        }

    @staticmethod
    def _to_event(item: dict) -> ExecutionEvent:
        return ExecutionEvent(
            job_id=UUID(item["job_id"]),
            event_id=item["event_id"],
            event_type=EventType(item["event_type"]),
            occurred_at=datetime.fromisoformat(item["occurred_at"]),
            attempt=int(item["attempt"]),
            worker_id=item["worker_id"],
        )

    def append(self, event: ExecutionEvent) -> bool:
        try:
            self._table.put_item(
                Item=self._to_item(event),
                ConditionExpression=(
                    "attribute_not_exists(job_id) AND attribute_not_exists(event_id)"
                ),
            )

            return True

        except ClientError as exc:
            if exc.response["Error"]["Code"] != ("ConditionalCheckFailedException"):
                raise

            existing = self.get(
                event.job_id,
                event.event_id,
            )

            if existing != event:
                raise ValueError("Conflicting event with identical key") from exc

            return False

    def get(
        self,
        job_id: UUID,
        event_id: str,
    ) -> ExecutionEvent | None:
        response = self._table.get_item(
            Key={
                "job_id": str(job_id),
                "event_id": event_id,
            },
            ConsistentRead=True,
        )

        item = response.get("Item")

        if item is None:
            return None

        return self._to_event(item)

    def list_events(
        self,
        job_id: UUID,
        limit: int = 50,
        cursor: str | None = None,
    ) -> EventPage:
        if not 1 <= limit <= 100:
            raise ValueError("Limit must be between 1 and 100")

        options = {
            "KeyConditionExpression": Key("job_id").eq(str(job_id)),
            "ConsistentRead": True,
            "ScanIndexForward": True,
            "Limit": limit,
        }

        if cursor is not None:
            options["ExclusiveStartKey"] = {
                "job_id": str(job_id),
                "event_id": cursor,
            }

        response = self._table.query(**options)

        events = tuple(self._to_event(item) for item in response["Items"])

        last_key = response.get("LastEvaluatedKey")

        return EventPage(
            events=events,
            next_cursor=(last_key["event_id"] if last_key else None),
        )
