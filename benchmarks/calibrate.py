"""Measure the raw hashing cost outside the pipeline and timed load tests."""

import argparse
import csv
import time
from pathlib import Path

from benchmarks.worker import execute
from nexus.domain.jobs import Job, TaskType


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    job = Job.submit(TaskType.SHA256, "x" * 16_384)
    with args.output.open("x", newline="") as file:
        writer = csv.writer(file)
        writer.writerow(["rounds", "repetition", "calls", "elapsed_seconds", "ms_per_call"])
        for rounds, calls in ((1, 5000), (2048, 40)):
            for _ in range(5):
                execute(job, rounds=rounds)
            for repetition in range(1, 6):
                started = time.perf_counter()
                for _ in range(calls):
                    execute(job, rounds=rounds)
                elapsed = time.perf_counter() - started
                writer.writerow([rounds, repetition, calls, elapsed, elapsed * 1000 / calls])


if __name__ == "__main__":
    main()
