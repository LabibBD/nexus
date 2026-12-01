from dataclasses import dataclass
from enum import StrEnum
from uuid import UUID

from nexus.domain.jobs import JobStatus
from nexus.messaging.messages import decode_job_message
from nexus.messaging.queue import JobQueue
from nexus.repositories.jobs import JobRepository


class DeadLetterOutcome(StrEnum):
    MALFORMED = "malformed"
    MISSING = "missing"
    RUNNING = "running"
    TERMINAL = "terminal"
    PENDING = "pending"


@dataclass(frozen=True, slots=True)
class DeadLetterResult:
    message_id: str
    job_id: UUID | None
    outcome: DeadLetterOutcome
    action: str = "retained"


class DeadLetterReconciler:
    def __init__(self, jobs: JobRepository, dead: JobQueue, source: JobQueue) -> None:
        self._jobs = jobs
        self._dead = dead
        self._source = source

    def reconcile_one(self, *, apply: bool = False) -> DeadLetterResult | None:
        delivery = self._dead.receive(wait_seconds=1)
        if delivery is None:
            return None

        try:
            job_id = decode_job_message(delivery.body)
        except ValueError:
            return DeadLetterResult(delivery.message_id, None, DeadLetterOutcome.MALFORMED)

        job = self._jobs.get(job_id)
        if job is None:
            outcome = DeadLetterOutcome.MISSING
        elif job.status == JobStatus.PENDING:
            outcome = DeadLetterOutcome.PENDING
        elif job.status == JobStatus.RUNNING:
            outcome = DeadLetterOutcome.RUNNING
        else:
            outcome = DeadLetterOutcome.TERMINAL

        action = "retained"
        if apply and outcome == DeadLetterOutcome.PENDING:
            # An ambiguous send or failed delete can duplicate replay. SQL execution
            # guards terminal jobs, and the original survives an unsuccessful send.
            self._source.publish(job_id)
            self._dead.acknowledge(delivery)
            action = "replayed"
        elif apply and outcome == DeadLetterOutcome.TERMINAL:
            self._dead.acknowledge(delivery)
            action = "acknowledged"

        return DeadLetterResult(delivery.message_id, job_id, outcome, action)
