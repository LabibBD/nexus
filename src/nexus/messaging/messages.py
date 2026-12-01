import json
from uuid import UUID


def encode_job_message(job_id: UUID) -> str:
    return json.dumps(
        {
            "schema_version": 1,
            "job_id": str(job_id),
        }
    )


def decode_job_message(body: str) -> UUID:
    payload = json.loads(body)

    if not isinstance(payload, dict):
        raise ValueError("Expected a JSON object")

    version = payload.get("schema_version")

    if type(version) is not int or version != 1:
        raise ValueError("Unsupported message schema")

    job_id = payload.get("job_id")

    if not isinstance(job_id, str):
        raise ValueError("Invalid job identifier")

    return UUID(job_id)
