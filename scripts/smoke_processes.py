import hashlib
import json
import os
import socket
import subprocess
import sys
import time
from contextlib import ExitStack, contextmanager
from urllib.request import ProxyHandler, Request, build_opener
from uuid import UUID, uuid4

from dotenv import dotenv_values
from sqlalchemy import func, select
from sqlalchemy.engine import make_url

from nexus.db.models import AuditOutboxRow
from nexus.db.session import build_engine
from nexus.repositories.dynamodb import (
    DynamoDBExecutionEventRepository,
    create_local_dynamodb_resource,
    ensure_event_table,
)


@contextmanager
def start_process(*args, env):
    process = subprocess.Popen(
        [sys.executable, "-m", *args],
        env=env,
    )

    print(
        "STARTED:",
        process.pid,
        " ".join(args),
        flush=True,
    )

    try:
        yield process
    finally:
        if process.poll() is None:
            process.terminate()

        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()

        print("STOPPED:", process.pid, flush=True)


def check_alive(processes):
    for process in processes:
        if process.poll() is not None:
            raise RuntimeError(f"Process {process.pid} exited unexpectedly")


def verify_audit(env, expected, processes):
    resource = create_local_dynamodb_resource(env["NEXUS_DYNAMODB_ENDPOINT_URL"])

    engine = build_engine(env["NEXUS_DATABASE_URL"])

    try:
        table = ensure_event_table(
            resource,
            env["NEXUS_DYNAMODB_TABLE_NAME"],
        )

        repository = DynamoDBExecutionEventRepository(table)

        job_ids = [UUID(job_id) for job_id in expected]
        deadline = time.monotonic() + 60

        while True:
            check_alive(processes)

            verified = 0

            for job_id in job_ids:
                events = repository.list_events(job_id).events

                assert len(events) <= 2

                if len(events) != 2:
                    continue

                assert [event.event_type.value for event in events] == ["started", "completed"]

                assert all(event.attempt == 1 for event in events)

                assert events[0].worker_id == events[1].worker_id

                verified += 1

            with engine.connect() as connection:
                delivered = connection.execute(
                    select(func.count())
                    .select_from(AuditOutboxRow)
                    .where(
                        AuditOutboxRow.job_id.in_(job_ids),
                        AuditOutboxRow.delivered_at.is_not(None),
                    )
                ).scalar_one()

            if verified == len(job_ids) and delivered == 2 * len(job_ids):
                break

            if time.monotonic() >= deadline:
                raise TimeoutError(
                    f"Audit delivery incomplete: {verified} jobs, {delivered} delivered events"
                )

            time.sleep(0.25)

        print(
            f"{verified}/{len(job_ids)} AUDIT HISTORIES VERIFIED",
            flush=True,
        )
        print(
            f"{delivered} DYNAMODB EVENTS DELIVERED",
            flush=True,
        )

    finally:
        resource.meta.client.close()
        engine.dispose()


def main():
    config = dotenv_values(".env")
    env = os.environ.copy()

    env.update({key: value for key, value in config.items() if value is not None})

    database = make_url(env["NEXUS_DATABASE_URL"])

    assert database.database == "nexus"
    assert database.host in {"127.0.0.1", "localhost"}

    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]

    base = f"http://127.0.0.1:{port}"
    opener = build_opener(ProxyHandler({}))

    def request(path, payload=None):
        data = json.dumps(payload).encode() if payload is not None else None

        req = Request(
            base + path,
            data=data,
            headers={"Content-Type": "application/json"},
        )

        with opener.open(req, timeout=5) as response:
            return response.status, json.load(response)

    with ExitStack() as stack:
        api = stack.enter_context(
            start_process(
                "uvicorn",
                "nexus.main:create_postgres_app",
                "--factory",
                "--host",
                "127.0.0.1",
                "--port",
                str(port),
                env=env,
            )
        )

        for _ in range(50):
            check_alive([api])

            try:
                status, _ = request("/health")

                if status == 200:
                    break
            except OSError:
                time.sleep(0.2)
        else:
            raise RuntimeError("API startup timed out")

        expected = {}
        run_id = uuid4().hex[:8]

        for index in range(12):
            payload = f"NEXUS-{run_id}-job-{index}"

            status, job = request(
                "/api/v1/jobs",
                {
                    "task_type": "sha256",
                    "input_text": payload,
                },
            )

            assert status == 201
            assert job["status"] == "pending"

            expected[job["id"]] = hashlib.sha256(payload.encode()).hexdigest()

        print("12 JOBS SUBMITTED", flush=True)

        processes = [api]

        for role in ("worker", "worker", "publisher", "audit-publisher"):
            process = stack.enter_context(
                start_process(
                    "nexus.runtime",
                    role,
                    env=env,
                )
            )
            processes.append(process)

        remaining = set(expected)
        deadline = time.monotonic() + 60

        while remaining:
            check_alive(processes)

            if time.monotonic() >= deadline:
                raise TimeoutError(f"Unfinished jobs: {remaining}")

            for job_id in list(remaining):
                status, job = request(f"/api/v1/jobs/{job_id}")

                assert status == 200

                if job["status"] == "failed":
                    raise RuntimeError(job)

                if job["status"] == "succeeded":
                    assert job["result"] == expected[job_id]
                    remaining.remove(job_id)

                    print(
                        "RESULT VERIFIED:",
                        job_id,
                        flush=True,
                    )

            time.sleep(0.2)

        check_alive(processes)

        print("12/12 COMPUTATIONAL RESULTS VERIFIED")
        verify_audit(env, expected, processes)
        print("INDEPENDENT PROCESS PIPELINE VERIFIED")

    print("ALL APPLICATION PROCESSES STOPPED")


if __name__ == "__main__":
    main()
