"""Benchmark-profile worker. The production image and SHA-256 API stay unchanged."""

import hashlib
import os
import sys
from functools import partial

from nexus import runtime
from nexus.domain.jobs import Job
from nexus.domain.retries import RetryableTaskError
from nexus.services.worker import Worker

FAILURE_PREFIX = "nexus-benchmark:classified-failure:"


def execute(job: Job, *, rounds: int) -> str:
    if job.input_text.startswith(FAILURE_PREFIX):
        raise RetryableTaskError("benchmark classified failure")

    payload = job.input_text.encode()
    if rounds == 1:
        return hashlib.sha256(payload).hexdigest()

    # Each round depends on its predecessor so the measured work cannot be reused.
    state = b""
    for _ in range(rounds):
        digest = hashlib.sha256(payload)
        digest.update(state)
        state = digest.digest()
    return state.hex()


if __name__ == "__main__":
    rounds = int(os.environ["NEXUS_BENCH_ROUNDS"])
    if not 1 <= rounds <= 4096:
        raise ValueError("Benchmark rounds must be between 1 and 4096")
    runtime.Worker = partial(Worker, execute=partial(execute, rounds=rounds))

    sys.argv = [sys.argv[0], "worker"]
    runtime.main()
