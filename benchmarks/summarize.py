"""Validate the retained dataset and summarize every measured configuration."""

import argparse
import json
import statistics
from collections import Counter, defaultdict
from pathlib import Path

from benchmarks.plot import memory_mib, read_csv

DIMENSIONS = ("experiment", "rounds", "concurrency", "workers", "publishers", "audit_publishers")
LATENCIES = ("api_ms", "e2e_ms", "audit_ms", "dispatch_ms", "queue_to_start_ms", "worker_ms")


def range_summary(values):
    return {"median": statistics.median(values), "min": min(values), "max": max(values)}


def summarize(root):
    trials = [json.loads(line) for line in (root / "trials.jsonl").read_text().splitlines()]
    expected = {trial["trial"]: trial["jobs"] for trial in trials}
    job_ids, event_ids = set(), set()
    job_counts, audit_counts = Counter(), Counter()
    workers = defaultdict(set)
    for row in read_csv(root, "jobs.csv"):
        assert row["job_id"] not in job_ids and row["attempt_count"] == "1", row
        job_ids.add(row["job_id"])
        job_counts[row["trial"]] += 1
        workers[row["trial"]].add(row["worker_id"])
    for row in read_csv(root, "audit.csv"):
        assert row["event_id"] not in event_ids and row["delivered_at"], row
        event_ids.add(row["event_id"])
        audit_counts[row["trial"]] += 1
    assert job_counts == Counter(expected)
    assert audit_counts == Counter({trial: jobs * 2 for trial, jobs in expected.items()})

    sample_sessions = Counter()
    sample_waits = Counter()
    for row in read_csv(root, "postgres.csv"):
        key = (row["trial"], row["observed_at"], row["role"])
        sample_sessions[key] += int(row["count"])
        if row["state"] == "active":
            sample_waits[(row["trial"], row["wait_event_type"], row["wait_event"])] += int(
                row["count"]
            )
    metadata = json.loads((root / "metadata.json").read_text())
    resources = defaultdict(lambda: [0.0, 0.0])
    for row in read_csv(root, "resources.csv"):
        key = (row["trial"], row["sample_started_at"])
        resources[key][0] += float(row["cpu_percent"])
        resources[key][1] += memory_mib(row["memory_usage"])

    groups = defaultdict(list)
    for trial in trials:
        groups[tuple(trial[key] for key in DIMENSIONS)].append(trial)
    configs = []
    for key, rows in sorted(groups.items()):
        ids = {row["trial"] for row in rows}
        connection_max = {}
        waits = Counter()
        for (trial, _, role), count in sample_sessions.items():
            if trial in ids:
                connection_max[role] = max(count, connection_max.get(role, 0))
        for (trial, kind, event), count in sample_waits.items():
            if trial in ids:
                waits[f"{kind or 'running'}:{event or '-'}"] += count
        samples = [values for (trial, _), values in resources.items() if trial in ids]
        configs.append(
            {
                **dict(zip(DIMENSIONS, key, strict=True)),
                "trials": sorted(ids),
                "throughput_jobs_s": range_summary([row["throughput_jobs_s"] for row in rows]),
                **{
                    metric: {
                        percentile: range_summary([row[metric][percentile] for row in rows])
                        for percentile in ("p50", "p95", "p99")
                    }
                    for metric in LATENCIES
                },
                "observed_workers": range_summary([len(workers[trial]) for trial in ids]),
                "connection_max": connection_max,
                "postgres_active_sample_counts_by_wait": dict(waits.most_common()),
                "docker_cpu_percent": range_summary([s[0] for s in samples]),
                "docker_memory_mib": range_summary([s[1] for s in samples]),
            }
        )
    return {
        "project": metadata["project"],
        "trials": len(trials),
        "jobs": len(job_ids),
        "audit_events": len(event_ids),
        "configurations": configs,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("results", type=Path)
    args = parser.parse_args()
    print(json.dumps(summarize(args.results), indent=2))


if __name__ == "__main__":
    main()
