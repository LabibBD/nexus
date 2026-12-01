"""Verify an already-running isolated Compose deployment."""

import argparse
import hashlib
import json
import os
import re
import subprocess
import time
from urllib.request import ProxyHandler, Request, build_opener


def compose(*args: str) -> str:
    return subprocess.run(
        ["docker", "compose", *args],
        check=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT if args[0] == "logs" else None,
        text=True,
        timeout=60,
    ).stdout.strip()


def wait_for(check, description: str, timeout: int = 45):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = check()
        if result:
            return result
        time.sleep(0.2)
    raise TimeoutError(f"Timed out waiting for {description}")


def verify_audit(job_ids: list[str]) -> None:
    # Query from the Compose network through the real DynamoDB adapter.
    code = """
import json
import os
import sys
from uuid import UUID
from nexus.repositories.dynamodb import (
    DynamoDBExecutionEventRepository, create_local_dynamodb_resource,
)
resource = create_local_dynamodb_resource(os.environ["NEXUS_DYNAMODB_ENDPOINT_URL"])
try:
    repo = DynamoDBExecutionEventRepository(resource.Table(os.environ["NEXUS_DYNAMODB_TABLE_NAME"]))
    print(json.dumps([
        [(event.event_type.value, event.attempt) for event in repo.list_events(UUID(job_id)).events]
        for job_id in sys.argv[1:]
    ]))
finally:
    resource.meta.client.close()
"""
    expected = [[["started", 1], ["completed", 1]]] * len(job_ids)
    wait_for(
        lambda: json.loads(
            compose("exec", "-T", "audit-publisher", "python", "-c", code, *job_ids)
        ) == expected,
        "one started/completed audit pair for each job",
    )


def wait_for_dispatch(job_ids: list[str]) -> None:
    code = """
import sys
from uuid import UUID
from sqlalchemy import select
from nexus.db.models import OutboxRow
from nexus.db.session import build_engine, configured_database_url
engine = build_engine(configured_database_url())
try:
    with engine.connect() as connection:
        dispatched = connection.scalars(
            select(OutboxRow.job_id).where(
                OutboxRow.job_id.in_([UUID(value) for value in sys.argv[1:]]),
                OutboxRow.published_at.is_not(None),
            )
        ).all()
    print(len(dispatched))
finally:
    engine.dispose()
"""
    wait_for(
        lambda: int(compose("exec", "-T", "publisher", "python", "-c", code, *job_ids))
        == len(job_ids),
        "SQL dispatch markers to commit while workers are stopped",
    )


def verify_telemetry(base, opener, workers: int, jobs: int) -> None:
    def count(role: str, outcome: str, replica: int = 1) -> float:
        code = (
            "from urllib.request import urlopen; "
            "print(urlopen('http://127.0.0.1:9100/metrics', timeout=3).read().decode())"
        )
        metrics = compose("exec", "-T", "--index", str(replica), role, "python", "-c", code)
        match = re.search(
            r'^nexus_runtime_iterations_total\{outcome="' + outcome + r'",role="' + role
            + r'"\} ([0-9.e+]+)$',
            metrics,
            re.MULTILINE,
        )
        return float(match.group(1)) if match else 0

    with opener.open(base + "/metrics", timeout=5) as response:
        metrics = response.read().decode()
    assert 'route="/api/v1/jobs",status="201"' in metrics

    assert count("publisher", "published") >= jobs
    assert sum(count("worker", "completed", i) for i in range(1, workers + 1)) >= jobs
    assert count("audit-publisher", "delivered") >= 2 * jobs

    def has_request_log() -> bool:
        for line in compose("logs", "--no-log-prefix", "--tail", "100", "api").splitlines():
            if line.startswith("{"):
                entry = json.loads(line)
                if entry.get("role") == "api" and entry.get("status") == 201:
                    return True
        return False

    wait_for(has_request_log, "structured API submission logs")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workers", type=int, default=2)
    parser.add_argument(
        "--exercise-audit-recovery", action="store_true",
        help="Stop and start DynamoDB in the isolated test project",
    )
    parser.add_argument(
        "--exercise-queue-recovery", action="store_true",
        help="Recreate ElasticMQ while dispatched messages are waiting",
    )
    args = parser.parse_args()
    if (args.exercise_audit_recovery or args.exercise_queue_recovery) and not os.environ.get(
        "COMPOSE_PROJECT_NAME", ""
    ).startswith("nexus-test-"):
        parser.error("The outage exercise requires an isolated nexus-test-* COMPOSE_PROJECT_NAME")

    assert len(compose("ps", "-q", "worker").splitlines()) == args.workers
    base = f"http://{compose('port', 'api', '8080')}"
    opener = build_opener(ProxyHandler({}))

    def request(path: str, payload: dict | None = None):
        data = json.dumps(payload).encode() if payload is not None else None
        req = Request(f"{base}{path}", data=data, headers={"Content-Type": "application/json"})
        with opener.open(req, timeout=5) as response:
            return response.status, json.load(response)

    assert request("/ready") == (200, {"status": "ready"})
    jobs = {}
    original_audit = None
    original_restarts = None

    def inspect_audit(format_string: str) -> str:
        return subprocess.check_output(
            ["docker", "inspect", "--format", format_string, original_audit],
            text=True,
            timeout=10,
        ).strip()
    try:
        if args.exercise_queue_recovery:
            compose("stop", "worker")
        if args.exercise_audit_recovery:
            compose("stop", "audit-publisher", "dynamodb")
            compose("up", "-d", "--no-deps", "--force-recreate", "audit-publisher")
            original_audit = compose("ps", "-q", "audit-publisher")
            assert original_audit
            original_restarts = inspect_audit("{{.RestartCount}}")
            wait_for(
                lambda: "initialization failed; retrying" in compose(
                    "logs", "audit-publisher"
                ),
                "audit publisher to observe DynamoDB unavailable at startup",
            )

        for index in range(6):
            payload = f"compose end-to-end {index}"
            status, job = request("/api/v1/jobs", {"task_type": "sha256", "input_text": payload})
            assert status == 201 and job["status"] == "pending"
            jobs[job["id"]] = hashlib.sha256(payload.encode()).hexdigest()

        if args.exercise_queue_recovery:
            wait_for_dispatch(list(jobs))
            old_queue = compose("ps", "-q", "sqs")
            compose("up", "-d", "--no-deps", "--force-recreate", "--wait", "sqs")
            assert compose("ps", "-q", "sqs") != old_queue
            compose("start", "worker")
            assert len(compose("ps", "-q", "worker").splitlines()) == args.workers

        def all_complete() -> bool:
            for job_id, expected in jobs.items():
                status, job = request(f"/api/v1/jobs/{job_id}")
                assert status == 200 and job["status"] != "failed"
                if job["status"] != "succeeded":
                    return False
                assert job["result"] == expected
            return True

        wait_for(all_complete, "all six SHA-256 results")
    finally:
        if args.exercise_audit_recovery:
            compose("start", "dynamodb")
        if args.exercise_queue_recovery:
            compose("start", "worker")

    if original_audit:
        wait_for(
            lambda: inspect_audit("{{.State.Health.Status}}") == "healthy",
            "original audit container to become healthy",
        )
        assert compose("ps", "-q", "audit-publisher") == original_audit
        assert inspect_audit("{{.RestartCount}}") == original_restarts
    verify_audit(list(jobs))
    verify_telemetry(base, opener, args.workers, len(jobs))
    print(
        f"Verified {args.workers} workers, {len(jobs)} SQL results, "
        f"and {2 * len(jobs)} audit events"
    )


if __name__ == "__main__":
    main()
