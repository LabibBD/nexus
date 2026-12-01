"""Run the replicated Compose benchmark. See benchmarks/README.md."""

import argparse
import asyncio
import csv
import json
import os
import platform
import random
import statistics
import subprocess
import time
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path
from uuid import UUID

import httpx2
from sqlalchemy import create_engine, select, text
from sqlalchemy.engine import URL

from benchmarks.worker import execute
from nexus.db.models import AuditOutboxRow, JobRow, OutboxRow
from nexus.domain.jobs import Job, TaskType
from nexus.messaging.sqs import SQSJobQueue, create_local_sqs_client
from nexus.repositories.dynamodb import (
    DynamoDBExecutionEventRepository,
    create_local_dynamodb_resource,
)

COMPOSE = [
    "docker",
    "compose",
    "--env-file",
    "/dev/null",
    "-f",
    "compose.yaml",
    "-f",
    "benchmarks/compose.yaml",
]
SUCCESS = {"succeeded", "failed"}


def utcnow():
    return datetime.now(UTC)


def milliseconds(end, start):
    return (end - start).total_seconds() * 1000


def quantiles(values):
    p = statistics.quantiles(values, n=100, method="inclusive")
    return {"p50": p[49], "p95": p[94], "p99": p[98]}


def command(*parts, env=None):
    return subprocess.check_output(parts, env=env, text=True, timeout=120).strip()


def append_rows(path, rows):
    if not rows:
        return
    new = not path.exists()
    with path.open("a", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=rows[0].keys())
        if new:
            writer.writeheader()
        writer.writerows(rows)


def blocking_snapshot(engine, job_ids):
    statement = (
        select(
            JobRow.id,
            JobRow.created_at,
            JobRow.updated_at,
            JobRow.status,
            JobRow.result,
            JobRow.attempt_count,
            OutboxRow.published_at,
        )
        .join(OutboxRow, OutboxRow.job_id == JobRow.id)
        .where(JobRow.id.in_(job_ids))
    )
    with engine.connect() as connection:
        jobs = connection.execute(statement).mappings().all()
        if len(jobs) != len(job_ids) or any(row["status"] not in SUCCESS for row in jobs):
            return None
        events = (
            connection.execute(
                select(AuditOutboxRow.__table__)
                .where(AuditOutboxRow.job_id.in_(job_ids))
                .order_by(AuditOutboxRow.occurred_at, AuditOutboxRow.event_id)
            )
            .mappings()
            .all()
        )
        return jobs, events


async def wait_for_snapshot(engine, ids, count, timeout=150):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        snapshot = await asyncio.to_thread(blocking_snapshot, engine, ids)
        if snapshot is not None:
            jobs, events = snapshot
            if len(events) > count:
                raise AssertionError(f"Expected {count} audit events, saw {len(events)}")
            if len(events) == count and all(event["delivered_at"] for event in events):
                return jobs, events
        await asyncio.sleep(0.2)
    raise TimeoutError(f"Timed out waiting for {len(ids)} jobs and {count} audit events")


def sample_postgres(engine, trial):
    with engine.connect() as connection:
        counts = (
            connection.execute(
                text("""
            SELECT application_name AS role, state, wait_event_type, wait_event, count(*) AS count
            FROM pg_stat_activity
            WHERE datname = current_database() AND application_name LIKE 'nexus_%'
            GROUP BY application_name, state, wait_event_type, wait_event
        """)
            )
            .mappings()
            .all()
        )
    now = utcnow().isoformat()
    return [{"trial": trial, "observed_at": now, **row} for row in counts]


def sample_docker(containers, trial):
    now = utcnow().isoformat()
    output = command("docker", "stats", "--no-stream", "--format", "{{json .}}", *containers)
    rows = [json.loads(line) for line in output.splitlines()]
    return [
        {
            "trial": trial,
            "sample_started_at": now,
            "sample_finished_at": utcnow().isoformat(),
            "container": row["Name"],
            "cpu_percent": row["CPUPerc"].rstrip("%"),
            "memory_usage": row["MemUsage"].split(" / ")[0],
        }
        for row in rows
    ]


async def poll(sample, paused, output, stop):
    while not stop.is_set():
        output.extend(await asyncio.to_thread(sample))
        try:
            await asyncio.wait_for(stop.wait(), paused)
        except TimeoutError:
            pass


async def submit(client, payload, variant):
    start = utcnow()
    timer = time.perf_counter()
    response = await client.post(
        "/api/v1/jobs", json={"task_type": "sha256", "input_text": payload}
    )
    api_ms = (time.perf_counter() - timer) * 1000
    response.raise_for_status()
    data = response.json()
    assert response.status_code == 201 and data["status"] == "pending"
    return UUID(data["id"]), start, api_ms, variant


async def batch(client, engine, payloads, expected, count, concurrency):
    gate = asyncio.Semaphore(concurrency)

    async def send(index):
        variant = index % len(payloads)
        async with gate:
            return await submit(client, payloads[variant], variant)

    submissions = await asyncio.gather(*(send(index) for index in range(count)))
    lookup = {item[0]: item[1:] for item in submissions}
    assert len(lookup) == count, "API returned a duplicate job identifier"
    jobs, events = await wait_for_snapshot(engine, list(lookup), count * 2)
    event_counts = Counter((row["job_id"], row["event_type"], row["attempt"]) for row in events)
    assert all(
        event_counts[(job, kind, 1)] == 1 for job in lookup for kind in ("started", "completed")
    ), "Unexpected audit sequence or repeated execution"
    for row in jobs:
        assert row["status"] == "succeeded" and row["attempt_count"] == 1, dict(row)
        assert row["result"] == expected[lookup[row["id"]][2]], dict(row)
    return lookup, jobs, events


def build_details(trial, lookup, jobs, events):
    starts = {row["job_id"]: row for row in events if row["event_type"] == "started"}
    detail = []
    for row in jobs:
        job = row["id"]
        started, api_ms, variant = lookup[job]
        worker = starts[job]
        detail.append(
            {
                "trial": trial,
                "job_id": job,
                "variant": variant,
                "client_started_at": started,
                "api_ms": api_ms,
                "created_at": row["created_at"],
                "published_at": row["published_at"],
                "worker_started_at": worker["occurred_at"],
                "completed_at": row["updated_at"],
                "worker_id": worker["worker_id"],
                "attempt_count": row["attempt_count"],
                "result": row["result"],
                "e2e_ms": milliseconds(row["updated_at"], started),
                "dispatch_ms": milliseconds(row["published_at"], row["created_at"]),
                "queue_to_start_ms": milliseconds(worker["occurred_at"], row["published_at"]),
                "worker_ms": milliseconds(row["updated_at"], worker["occurred_at"]),
            }
        )
    audits = [
        {"trial": trial, **row, "audit_ms": milliseconds(row["delivered_at"], row["occurred_at"])}
        for row in events
    ]
    elapsed = max(row["updated_at"] for row in jobs) - min(s[0] for s in lookup.values())
    return detail, audits, elapsed.total_seconds()


def verify_dynamo(audit_repository, ids):
    for job_id in ids:
        events = audit_repository.list_events(job_id).events
        assert [(str(event.event_type), event.attempt) for event in events] == [
            ("started", 1),
            ("completed", 1),
        ], job_id


async def measure(trial, args, client, engine, payloads, expected, config, containers, audit):
    tag = trial["trial"]
    pg_samples, docker_samples = [], []
    stop = asyncio.Event()
    wall_started, monotonic_started = utcnow(), time.monotonic()
    samplers = [
        asyncio.create_task(poll(lambda: sample_postgres(engine, tag), 0.25, pg_samples, stop)),
        asyncio.create_task(
            poll(lambda: sample_docker(containers, tag), 0.5, docker_samples, stop)
        ),
    ]
    try:
        lookup, jobs, events = await batch(
            client, engine, payloads, expected, args.jobs, config["concurrency"]
        )
        observed_at = utcnow()
        clock_gap = (observed_at - wall_started).total_seconds() - (
            time.monotonic() - monotonic_started
        )
    finally:
        stop.set()
        await asyncio.gather(*samplers)
        append_rows(args.output / "postgres.csv", pg_samples)
        append_rows(args.output / "resources.csv", docker_samples)
    # Sample backend histories and public reads after the timed windows close.
    await asyncio.to_thread(verify_dynamo, audit, list(lookup)[:: max(1, len(lookup) // 8)][:8])
    for job_id in list(lookup)[:4]:
        response = await client.get(f"/api/v1/jobs/{job_id}")
        response.raise_for_status()
        assert response.json()["result"] == expected[lookup[job_id][2]]
    detail, audits, duration = build_details(tag, lookup, jobs, events)
    append_rows(args.output / "jobs.csv", detail)
    append_rows(args.output / "audit.csv", audits)
    result = {
        **trial,
        **config,
        "jobs": len(jobs),
        "duration_seconds": duration,
        "throughput_jobs_s": len(jobs) / duration,
        "all_audit_observed_at": observed_at.isoformat(),
        "wall_minus_monotonic_seconds": clock_gap,
        "resource_samples": len(docker_samples),
        "audit_ms": quantiles([row["audit_ms"] for row in audits]),
        **{
            key: quantiles([row[key] for row in detail])
            for key in (
                "api_ms",
                "e2e_ms",
                "dispatch_ms",
                "queue_to_start_ms",
                "worker_ms",
            )
        },
    }
    with (args.output / "trials.jsonl").open("a") as file:
        file.write(json.dumps(result) + "\n")
    print(
        f"{tag}: {result['throughput_jobs_s']:.1f} jobs/s; "
        f"API p95 {result['api_ms']['p95']:.1f} ms; "
        f"audit p95 {result['audit_ms']['p95']:.1f} ms",
        flush=True,
    )


def configure(config):
    env = {**os.environ, "NEXUS_BENCH_ROUNDS": str(config["rounds"])}
    subprocess.run(
        [
            *COMPOSE,
            "up",
            "-d",
            "--wait",
            "--wait-timeout",
            "90",
            "--scale",
            f"worker={config['workers']}",
            "--scale",
            f"publisher={config['publishers']}",
            "--scale",
            f"audit-publisher={config['audit_publishers']}",
        ],
        env=env,
        check=True,
        timeout=120,
        stdout=subprocess.DEVNULL,
    )
    return command(*COMPOSE, "ps", "-q", env=env).splitlines()


def write_metadata(args, api_port, sql_port):
    cpu = command("lscpu", "--json")
    ps = command("docker", "info", "--format", "{{.NCPU}} {{.MemTotal}} {{.ServerVersion}}")
    engine_images = dict(
        line.split(" ", 1)
        for line in command(
            *COMPOSE,
            "ps",
            "--format",
            "{{.Service}} {{.Image}}",
        ).splitlines()
        if " " in line
    )
    metadata = {
        "started_at": utcnow().isoformat(),
        "revision": command("git", "rev-parse", "HEAD"),
        "python": platform.python_version(),
        "platform": platform.platform(),
        "os": platform.freedesktop_os_release(),
        "lscpu": json.loads(cpu),
        "docker_info": ps,
        "docker_compose": command("docker", "compose", "version"),
        "image_ids": {
            name: command("docker", "image", "inspect", "--format", "{{.Id}}", image)
            for name, image in engine_images.items()
        },
        "job_payload_bytes": 16_384,
        "jobs_per_trial": args.jobs,
        "warmup_jobs_per_configuration": args.warmup,
        "trials": args.trials,
        "configuration_seed": args.seed,
        "api_port": api_port,
        "postgres_port": sql_port,
        "project": os.environ["COMPOSE_PROJECT_NAME"],
        "api_max_overflow": int(os.environ.get("NEXUS_BENCH_API_MAX_OVERFLOW", "10")),
        "governor": sorted(
            {
                path.read_text().strip()
                for path in Path("/sys/devices/system/cpu").glob("cpu*/cpufreq/scaling_governor")
            }
        ),
    }
    (args.output / "metadata.json").write_text(json.dumps(metadata, indent=2) + "\n")


async def run(args, api_port, sql_port):
    engine = create_engine(
        URL.create(
            "postgresql+psycopg",
            username="nexus",
            password="nexus_local_dev",
            host="127.0.0.1",
            port=sql_port,
            database="nexus",
        ),
        connect_args={"application_name": "benchmark_observer"},
    )
    payloads = [(f"nexus-bench-{variant:02d}-" * 2000)[:16_384] for variant in range(16)]
    assert all(len(payload) == 16_384 for payload in payloads)
    workload_hashes = {
        rounds: [
            execute(Job.submit(TaskType.SHA256, payload), rounds=rounds) for payload in payloads
        ]
        for rounds in args.rounds
    }
    configs = [
        {
            "workers": workers,
            "concurrency": concurrency,
            "rounds": rounds,
            "publishers": 1,
            "audit_publishers": 1,
            "experiment": "matrix",
        }
        for rounds in args.rounds
        for workers in args.workers
        for concurrency in args.concurrency
    ]
    if args.fault_only:
        configs = []
    random.Random(args.seed).shuffle(configs)
    if args.publisher_diagnostic and not args.fault_only:
        configs.extend(
            {
                "workers": 4,
                "concurrency": max(args.concurrency),
                "rounds": min(args.rounds),
                "publishers": dispatch,
                "audit_publishers": audit,
                "experiment": "publisher-diagnostic",
            }
            for dispatch, audit in ((1, 1), (2, 2), (2, 1), (1, 2))
        )
    resource = create_local_dynamodb_resource(
        f"http://127.0.0.1:{os.environ['NEXUS_DYNAMODB_PORT']}"
    )
    audit = DynamoDBExecutionEventRepository(resource.Table("nexus-execution-events"))
    try:
        for number, config in enumerate(configs, start=1):
            print(f"Configuration {number}/{len(configs)}: {config}", flush=True)
            containers = configure(config)
            async with httpx2.AsyncClient(
                base_url=f"http://127.0.0.1:{api_port}",
                timeout=25,
                trust_env=False,
                limits=httpx2.Limits(
                    max_connections=config["concurrency"],
                    max_keepalive_connections=config["concurrency"],
                ),
            ) as client:
                expected = workload_hashes[config["rounds"]]
                await batch(client, engine, payloads, expected, args.warmup, config["concurrency"])
                for repetition in range(1, args.trials + 1):
                    trial = {"trial": f"{number:02d}-{repetition}", "repetition": repetition}
                    await measure(
                        trial, args, client, engine, payloads, expected, config, containers, audit
                    )
        if args.fault_trials:
            await fault_trials(args, engine, api_port, audit)
    finally:
        engine.dispose()
        resource.meta.client.close()


async def fault_trials(args, engine, api_port, audit):
    config = {"workers": 4, "rounds": 2048, "publishers": 1, "audit_publishers": 1}
    broker = create_local_sqs_client(f"http://127.0.0.1:{os.environ['NEXUS_SQS_PORT']}")
    all_drained = True
    try:
        async with httpx2.AsyncClient(
            base_url=f"http://127.0.0.1:{api_port}",
            timeout=25,
            trust_env=False,
        ) as client:
            for repetition in range(1, args.fault_trials + 1):
                queue_name = f"nexus-bench-fault-{repetition}" if args.fault_only else "nexus-jobs"
                os.environ["NEXUS_SQS_QUEUE_NAME"] = queue_name
                configure(config)
                queue_url = broker.get_queue_url(QueueName=queue_name)["QueueUrl"]
                dead_url = broker.get_queue_url(QueueName=f"{queue_name}-dlq")["QueueUrl"]
                queue = SQSJobQueue(broker, queue_url)
                drained = await fault_trial(
                    args, engine, client, broker, queue, queue_url, dead_url, repetition, audit
                )
                all_drained &= drained
        if not all_drained:
            raise RuntimeError("One or more fault trials exceeded the broker drain deadline")
    finally:
        broker.close()


async def fault_trial(args, engine, client, broker, queue, queue_url, dead_url, repetition, audit):
    count = 20
    payload = "nexus-benchmark:duplicate:" + "d" * 16000
    expected = execute(Job.submit(TaskType.SHA256, payload), rounds=2048)
    samples = await asyncio.gather(*(submit(client, payload, 0) for _ in range(count)))
    ids = [item[0] for item in samples]
    assert len(set(ids)) == count
    injected_at = time.monotonic()
    for job_id in ids:
        queue.publish(job_id)
        queue.publish(job_id)

    failed_payload = "nexus-benchmark:classified-failure:always"
    failure, failure_start, api_ms, _ = await submit(client, failed_payload, 0)
    jobs, events = await wait_for_snapshot(engine, ids, count * 2)
    expected_events = Counter(
        (job_id, event, 1) for job_id in ids for event in ("started", "completed")
    )
    assert Counter((e["job_id"], e["event_type"], e["attempt"]) for e in events) == expected_events
    assert all(row["attempt_count"] == 1 and row["result"] == expected for row in jobs)
    failed, failures = await wait_for_snapshot(engine, [failure], 6)
    assert failed[0]["status"] == "failed" and failed[0]["attempt_count"] == 3
    assert [(event["event_type"], event["attempt"]) for event in failures] == [
        (kind, attempt) for attempt in (1, 2, 3) for kind in ("started", "failed")
    ]
    gaps = [
        milliseconds(failures[index + 1]["occurred_at"], failures[index]["occurred_at"])
        for index in (1, 3)
    ]
    assert gaps[0] >= 2000 and gaps[1] >= 4000, gaps

    deadline = injected_at + args.duplicate_timeout
    broker_counts = []
    while True:
        attrs = broker.get_queue_attributes(
            QueueUrl=queue_url,
            AttributeNames=[
                "ApproximateNumberOfMessages",
                "ApproximateNumberOfMessagesNotVisible",
                "ApproximateNumberOfMessagesDelayed",
            ],
        )["Attributes"]
        elapsed = time.monotonic() - injected_at
        broker_counts.append({"repetition": repetition, "elapsed_seconds": elapsed, **attrs})
        drained = all(int(value) == 0 for value in attrs.values())
        if drained or time.monotonic() >= deadline:
            break
        await asyncio.sleep(1)
    append_rows(args.output / "fault-queue.csv", broker_counts)
    append_rows(
        args.output / "fault-audit.csv", [{"repetition": repetition, **event} for event in failures]
    )
    final_jobs, final_events = await asyncio.to_thread(blocking_snapshot, engine, ids)
    assert len(final_events) == count * 2
    assert all(row["attempt_count"] == 1 and row["result"] == expected for row in final_jobs)
    await asyncio.to_thread(verify_dynamo, audit, ids)
    dead = int(
        broker.get_queue_attributes(
            QueueUrl=dead_url,
            AttributeNames=["ApproximateNumberOfMessages"],
        )["Attributes"]["ApproximateNumberOfMessages"]
    )
    append_rows(
        args.output / "faults.csv",
        [
            {
                "repetition": repetition,
                "duplicate_jobs": count,
                "copies_injected": 2 * count,
                "verified_results": len(final_jobs),
                "audit_events": len(final_events),
                "failure_job_id": failure,
                "failure_api_ms": api_ms,
                "retry_1_ms": gaps[0],
                "retry_2_ms": gaps[1],
                "terminal_failure_ms": milliseconds(failed[0]["updated_at"], failure_start),
                "drained": drained,
                "drain_observed_s": elapsed,
                "dead_letters": dead,
            }
        ],
    )
    print(
        f"Fault trial {repetition}: {count} jobs verified; retry gaps {gaps}; "
        f"broker drained={drained} at {elapsed:.2f}s, dead letters={dead}",
        flush=True,
    )
    return drained and dead == 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--jobs", type=int, default=240)
    parser.add_argument("--warmup", type=int, default=48)
    parser.add_argument("--trials", type=int, default=3)
    parser.add_argument("--workers", type=int, nargs="+", default=[1, 2, 4, 8])
    parser.add_argument("--concurrency", type=int, nargs="+", default=[4, 32])
    parser.add_argument("--rounds", type=int, nargs="+", default=[1, 2048])
    parser.add_argument("--seed", type=int, default=20261201)
    parser.add_argument("--publisher-diagnostic", action="store_true")
    parser.add_argument("--fault-trials", type=int, default=0)
    parser.add_argument("--fault-only", action="store_true")
    parser.add_argument("--duplicate-timeout", type=int, default=95)
    args = parser.parse_args()
    if args.fault_trials < 0 or (args.fault_only and not args.fault_trials):
        parser.error("--fault-only requires a positive --fault-trials count")
    if args.duplicate_timeout < 1:
        parser.error("--duplicate-timeout must be positive")
    if not os.environ.get("COMPOSE_PROJECT_NAME", "").startswith("nexus-bench-"):
        parser.error("set COMPOSE_PROJECT_NAME to a dedicated nexus-bench-* project")
    ports = [
        int(os.environ[key])
        for key in (
            "NEXUS_API_PORT",
            "NEXUS_POSTGRES_PORT",
            "NEXUS_SQS_PORT",
            "NEXUS_DYNAMODB_PORT",
        )
    ]
    if len(set(ports)) != 4 or any(port in {8080, 5432, 9324, 8000} for port in ports):
        parser.error("use distinct non-default ports for benchmark isolation")
    if min(args.jobs, args.warmup) < 2 or args.trials < 1:
        parser.error("use at least two jobs per batch and one trial")
    if min(args.concurrency + args.workers + args.rounds) < 1 or max(args.rounds) > 4096:
        parser.error("worker counts and concurrency must be positive and rounds in 1..4096")
    args.output.mkdir(parents=True, exist_ok=False)
    write_metadata(args, *ports[:2])
    asyncio.run(run(args, *ports[:2]))


if __name__ == "__main__":
    main()
