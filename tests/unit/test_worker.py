from datetime import UTC, datetime, timedelta
from unittest.mock import Mock
from uuid import uuid4

import pytest

from nexus.messaging.messages import encode_job_message
from nexus.messaging.queue import Delivery, JobQueue
from nexus.repositories.jobs import ExecutionOutcome, JobExecutionRepository
from nexus.services import worker


@pytest.mark.parametrize(
    ("remaining", "delay"),
    [(None, None), (-0.1, None), (1.1, 2), (50_000, 43_200)],
)
def test_worker_defers_only_for_future_sql_retry(monkeypatch, remaining, delay):
    now = datetime(2026, 12, 1, tzinfo=UTC)
    monkeypatch.setattr(worker, "datetime", Mock(now=Mock(return_value=now)))
    job_id = uuid4()
    delivery = Delivery("message", "receipt", encode_job_message(job_id))
    queue = Mock(spec=JobQueue)
    queue.receive.return_value = delivery
    repository = Mock(spec=JobExecutionRepository)
    repository.execute_pending.return_value = ExecutionOutcome.RETRY
    repository.get_retry_at.return_value = (
        None if remaining is None else now + timedelta(seconds=remaining)
    )

    assert worker.Worker(repository, queue).run_once() == ExecutionOutcome.RETRY
    repository.get_retry_at.assert_called_once_with(job_id)
    queue.acknowledge.assert_not_called()
    if delay is None:
        queue.defer.assert_not_called()
    else:
        queue.defer.assert_called_once_with(delivery, delay)
