import hashlib
import json
import os
import socket
import subprocess
import sys
import time
from contextlib import ExitStack, contextmanager
from urllib.request import ProxyHandler, Request, build_opener
from uuid import uuid4

from dotenv import dotenv_values
from sqlalchemy.engine import make_url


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

        for role in ("worker", "worker", "publisher"):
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
        print("INDEPENDENT PROCESS PIPELINE VERIFIED")

    print("ALL APPLICATION PROCESSES STOPPED")


if __name__ == "__main__":
    main()
