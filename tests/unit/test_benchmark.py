import hashlib

import pytest

from benchmarks.run import quantiles
from benchmarks.worker import FAILURE_PREFIX, execute
from nexus.domain.jobs import Job, TaskType
from nexus.domain.retries import RetryableTaskError


def test_benchmark_baseline_preserves_normal_hash():
    job = Job.submit(TaskType.SHA256, "normal workload")
    assert execute(job, rounds=1) == hashlib.sha256(job.input_text.encode()).hexdigest()


def test_benchmark_cpu_profile_chains_hashes():
    job = Job.submit(TaskType.SHA256, "independent workload")
    payload = job.input_text.encode()
    first = hashlib.sha256(payload).digest()
    assert execute(job, rounds=2) == hashlib.sha256(payload + first).hexdigest()


def test_benchmark_fault_profile_uses_classified_failure():
    job = Job.submit(TaskType.SHA256, FAILURE_PREFIX + "test")
    with pytest.raises(RetryableTaskError):
        execute(job, rounds=1)


def test_benchmark_quantiles_interpolate():
    assert quantiles([0, 100]) == {"p50": 50, "p95": 95, "p99": 99}
