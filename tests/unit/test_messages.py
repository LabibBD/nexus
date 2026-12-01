from uuid import uuid4

import pytest

from nexus.messaging.messages import (
    decode_job_message,
    encode_job_message,
)
from nexus.messaging.sqs import create_local_sqs_client


def test_message_roundtrip():
    job_id = uuid4()
    assert decode_job_message(encode_job_message(job_id)) == job_id


@pytest.mark.parametrize(
    "body",
    [
        "not-json",
        "[]",
        "{}",
        '{"schema_version": 2}',
        '{"schema_version": true}',
        '{"schema_version": 1}',
        '{"schema_version": 1, "job_id": "invalid"}',
    ],
)
def test_invalid_message(body):
    with pytest.raises(ValueError):
        decode_job_message(body)


def test_remote_endpoint_rejected():
    with pytest.raises(ValueError, match="Only local"):
        create_local_sqs_client("https://sqs.us-west-2.amazonaws.com")
