"""Repeat the real worker and DynamoDB fault tests on an isolated test Compose project."""

import argparse
import csv
import os
import re
import subprocess
import sys
from pathlib import Path

from sqlalchemy.engine import make_url


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--trials", type=int, default=3)
    args = parser.parse_args()
    project = os.environ.get("COMPOSE_PROJECT_NAME", "")
    database_url = os.environ.get("NEXUS_TEST_DATABASE_URL")
    if not database_url or args.trials < 1:
        parser.error("set NEXUS_TEST_DATABASE_URL and request at least one trial")
    database = make_url(database_url)
    if (
        not project.startswith("nexus-bench-")
        or database.database != "nexus_test"
        or database.host not in {"127.0.0.1", "localhost"}
        or database.port in {None, 5432}
    ):
        parser.error("use a dedicated nexus-bench-* project and alternate-port nexus_test database")
    args.output.mkdir(parents=True, exist_ok=False)
    env = {**os.environ, "NEXUS_TEST_DYNAMODB_OUTAGE": "1"}
    for key, port in (
        ("NEXUS_TEST_SQS_ENDPOINT_URL", "NEXUS_SQS_PORT"),
        ("NEXUS_TEST_DYNAMODB_ENDPOINT_URL", "NEXUS_DYNAMODB_PORT"),
    ):
        if env.get(key) != f"http://127.0.0.1:{env.get(port)}":
            parser.error(f"{key} must match the isolated Compose port")
    base = [
        sys.executable,
        "-m",
        "pytest",
        "-p",
        "anyio.pytest_plugin",
        "-p",
        "pytest_cov.plugin",
        "-s",
        "-q",
    ]
    for trial in range(1, args.trials + 1):
        if trial == 1:
            extra = [
                "--cov=nexus",
                "--cov-report=term-missing",
                f"--cov-report=xml:{args.output / 'regression-coverage.xml'}",
            ]
        else:
            extra = ["-k", "worker_sigkill or real_dynamodb_outage"]
        output = subprocess.run(
            [*base, *extra],
            capture_output=True,
            text=True,
            env=env,
            timeout=150,
            check=False,
        )
        log = output.stdout + "\n" + output.stderr
        (args.output / f"trial-{trial}.log").write_text(log)
        print(log, flush=True)
        output.check_returncode()
        worker = re.search(r"SIGKILL to committed result observed in worker log: ([0-9.]+)s", log)
        dynamo = re.search(
            r"DynamoDB stop completion to 3 committed SQL results: ([0-9.]+)s; "
            r"restart request to 6 delivered audit events: ([0-9.]+)s; "
            r"undelivered after recovery: (\d+)",
            log,
        )
        if not worker or not dynamo:
            raise RuntimeError("Expected both recovery timing lines in a successful test run")
        with (args.output / "recovery.csv").open("a", newline="") as file:
            writer = csv.writer(file)
            if trial == 1:
                writer.writerow(
                    [
                        "trial",
                        "sigkill_to_commit_s",
                        "offline_to_three_sql_results_s",
                        "dynamo_restart_to_six_events_s",
                        "undelivered",
                    ]
                )
            writer.writerow([trial, worker[1], *dynamo.groups()])


if __name__ == "__main__":
    main()
