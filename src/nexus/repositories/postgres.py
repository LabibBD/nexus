from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session, sessionmaker

from nexus.db.models import AuditOutboxRow, JobRow, OutboxRow
from nexus.domain.events import EventType, ExecutionEvent
from nexus.domain.jobs import Job, JobStatus, TaskType
from nexus.domain.retries import MAX_ATTEMPTS, RetryableTaskError, retry_delay_seconds
from nexus.repositories.jobs import ExecutionOutcome


class PostgresJobRepository:
    def __init__(
        self,
        session_factory: sessionmaker[Session],
    ) -> None:
        self._sessions = session_factory

    @staticmethod
    def _to_domain(row: JobRow) -> Job:
        return Job(
            id=row.id,
            task_type=TaskType(row.task_type),
            input_text=row.input_text,
            status=JobStatus(row.status),
            created_at=row.created_at,
            updated_at=row.updated_at,
            result=row.result,
            error=row.error,
        )

    @staticmethod
    def _to_row(job: Job) -> JobRow:
        return JobRow(
            id=job.id,
            task_type=job.task_type.value,
            input_text=job.input_text,
            status=job.status.value,
            created_at=job.created_at,
            updated_at=job.updated_at,
            result=job.result,
            error=job.error,
        )

    def add(self, job: Job) -> None:
        try:
            with self._sessions.begin() as session:
                session.add(self._to_row(job))

                session.flush()

                if job.status == JobStatus.PENDING:
                    session.add(
                        OutboxRow(
                            job_id=job.id,
                            created_at=job.created_at,
                            published_at=None,
                        )
                    )

        except IntegrityError as exc:
            if getattr(exc.orig, "sqlstate", None) == "23505":
                raise ValueError(f"Job already exists: {job.id}") from exc
            raise

    def get(self, job_id: UUID) -> Job | None:
        with self._sessions() as session:
            row = session.get(JobRow, job_id)

            if row is None:
                return None

            return self._to_domain(row)

    def list_jobs(
        self,
        limit: int,
        offset: int,
    ) -> list[Job]:
        statement = (
            select(JobRow).order_by(JobRow.created_at, JobRow.id).limit(limit).offset(offset)
        )

        with self._sessions() as session:
            rows = session.scalars(statement).all()
            return [self._to_domain(row) for row in rows]

    @staticmethod
    def _record_audit(
        session: Session,
        event: ExecutionEvent,
    ) -> None:
        session.add(
            AuditOutboxRow(
                job_id=event.job_id,
                event_id=event.event_id,
                event_type=event.event_type.value,
                occurred_at=event.occurred_at,
                attempt=event.attempt,
                worker_id=event.worker_id,
                delivered_at=None,
            )
        )

    def get_retry_at(self, job_id: UUID) -> datetime | None:
        statement = select(JobRow.next_attempt_at).where(JobRow.id == job_id)
        with self._sessions() as session:
            return session.scalar(statement)

    def execute_pending(
        self,
        job_id: UUID,
        execute: Callable[[Job], str],
        *,
        worker_id: str = "local-worker",
    ) -> ExecutionOutcome:
        statement = select(JobRow).where(JobRow.id == job_id).with_for_update(skip_locked=True)
        terminal_statuses = (JobStatus.SUCCEEDED.value, JobStatus.FAILED.value)

        with self._sessions.begin() as session:
            row = session.scalars(statement).first()

            if row is None:
                # A duplicate may hold a lock while it checks a committed terminal row.
                # A snapshot can prove terminality without authorizing any execution.
                status = session.scalar(select(JobRow.status).where(JobRow.id == job_id))
                if status in terminal_statuses:
                    return ExecutionOutcome.ALREADY_TERMINAL
                return ExecutionOutcome.RETRY

            if row.status in terminal_statuses:
                return ExecutionOutcome.ALREADY_TERMINAL

            if row.status != JobStatus.PENDING.value:
                return ExecutionOutcome.RETRY

            if row.next_attempt_at is not None and row.next_attempt_at > datetime.now(UTC):
                return ExecutionOutcome.RETRY

            running = self._to_domain(row).start()

            row.attempt_count += 1
            attempt = row.attempt_count

            row.next_attempt_at = None
            row.status = running.status.value
            row.updated_at = running.updated_at

            self._record_audit(
                session,
                ExecutionEvent.create(
                    job_id,
                    EventType.STARTED,
                    attempt,
                    worker_id,
                ),
            )

            session.flush()

            try:
                result = execute(running)

            except RetryableTaskError as exc:
                failed = running.fail(str(exc) or "Task execution failed")

                self._record_audit(
                    session,
                    ExecutionEvent.create(
                        job_id,
                        EventType.FAILED,
                        attempt,
                        worker_id,
                    ),
                )

                row.updated_at = failed.updated_at

                if attempt >= MAX_ATTEMPTS:
                    row.status = failed.status.value
                    row.error = failed.error
                    row.result = None

                    return ExecutionOutcome.FAILED

                row.status = JobStatus.PENDING.value
                row.error = None
                row.result = None

                row.next_attempt_at = failed.updated_at + timedelta(
                    seconds=retry_delay_seconds(attempt)
                )

                return ExecutionOutcome.RETRY

            completed = running.succeed(result)

            self._record_audit(
                session,
                ExecutionEvent.create(
                    job_id,
                    EventType.COMPLETED,
                    attempt,
                    worker_id,
                ),
            )

            row.status = completed.status.value
            row.updated_at = completed.updated_at
            row.result = completed.result
            row.error = completed.error

            return ExecutionOutcome.COMPLETED
