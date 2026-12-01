"""Extract logged publisher transaction durations for job/event IDs in the dataset."""

import argparse
import csv
import json
import subprocess
from pathlib import Path

from benchmarks.run import COMPOSE


def keys(path, key):
    with path.open(newline="") as file:
        return {row[key]: row["trial"] for row in csv.DictReader(file)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("results", type=Path)
    args = parser.parse_args()
    jobs = keys(args.results / "jobs.csv", "job_id")
    events = keys(args.results / "audit.csv", "event_id")
    output = subprocess.check_output(
        [*COMPOSE, "logs", "--no-log-prefix", "publisher", "audit-publisher"],
        stderr=subprocess.STDOUT,
        text=True,
        timeout=45,
    )
    path = args.results / "publisher-spans.csv"
    width = ["trial", "role", "id", "duration_ms", "host"]
    with path.open("w", newline="") as file:
        writer = csv.writer(file)
        writer.writerow(width)
        for line in output.splitlines():
            if not line.startswith("{"):
                continue
            entry = json.loads(line)
            if "job_id" in entry and entry["job_id"] in jobs:
                key = entry["job_id"]
                trial = jobs[key]
            elif "event_id" in entry and entry["event_id"] in events:
                key = entry["event_id"]
                trial = events[key]
            else:
                continue
            writer.writerow(
                [
                    trial,
                    entry["role"],
                    key,
                    entry["duration_seconds"] * 1000,
                    entry["hostname"],
                ]
            )


if __name__ == "__main__":
    main()
