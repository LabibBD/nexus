import hashlib
import logging
import os
import socket
from collections.abc import Callable
from datetime import UTC, datetime
from math import ceil

from nexus.domain.jobs import Job
from nexus.messaging.messages import decode_job_message
from nexus.messaging.queue import JobQueue
from nexus.repositories.jobs import (
    ExecutionOutcome,
    JobExecutionRepository,
)

logger = logging.getLogger(__name__)


def hash_job(job: Job) -> str:
    return hashlib.sha256(job.input_text.encode("utf-8")).hexdigest()


class Worker:
    def __init__(
        self,
        repository: JobExecutionRepository,
        queue: JobQueue,
        execute: Callable[[Job], str] = hash_job,
        *,
        worker_id: str | None = None,
    ) -> None:
        self._repository = repository
        self._queue = queue
        self._execute = execute
        self._worker_id = worker_id or f"{socket.gethostname()}:{os.getpid()}"

    def run_once(
        self,
        wait_seconds: int = 10,
    ) -> ExecutionOutcome | None:
        delivery = self._queue.receive(wait_seconds=wait_seconds)

        if delivery is None:
            return None

        try:
            job_id = decode_job_message(delivery.body)
        except ValueError:
            logger.warning(
                "Invalid job message: %s",
                delivery.message_id,
                extra={"message_id": delivery.message_id},
            )
            return ExecutionOutcome.RETRY

        outcome = self._repository.execute_pending(job_id, self._execute, worker_id=self._worker_id)

        if outcome in (
            ExecutionOutcome.COMPLETED,
            ExecutionOutcome.FAILED,
            ExecutionOutcome.ALREADY_TERMINAL,
        ):
            self._queue.acknowledge(delivery)
        elif (retry_at := self._repository.get_retry_at(job_id)) is not None:
            remaining = ceil((retry_at - datetime.now(UTC)).total_seconds())
            if remaining > 0:
                self._queue.defer(delivery, min(remaining, 43_200))

        return outcome
