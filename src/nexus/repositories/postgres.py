from collections.abc import Callable
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session, sessionmaker

from nexus.db.models import AuditOutboxRow, JobRow, OutboxRow
from nexus.domain.events import EventType, ExecutionEvent
from nexus.domain.jobs import Job, JobStatus, TaskType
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

    def execute_pending(
        self,
        job_id: UUID,
        execute: Callable[[Job], str],
        *,
        worker_id: str = "local-worker",
    ) -> ExecutionOutcome:
        statement = select(JobRow).where(JobRow.id == job_id).with_for_update(skip_locked=True)

        with self._sessions.begin() as session:
            row = session.scalars(statement).first()

            if row is None:
                return ExecutionOutcome.RETRY

            if row.status in (
                JobStatus.SUCCEEDED.value,
                JobStatus.FAILED.value,
            ):
                return ExecutionOutcome.ALREADY_TERMINAL

            if row.status != JobStatus.PENDING.value:
                return ExecutionOutcome.RETRY

            running = self._to_domain(row).start()

            started_event = ExecutionEvent.create(
                job_id,
                EventType.STARTED,
                1,
                worker_id,
            )

            row.status = running.status.value
            row.updated_at = running.updated_at

            session.flush()

            result = execute(running)
            completed = running.succeed(result)

            completed_event = ExecutionEvent.create(
                job_id,
                EventType.COMPLETED,
                1,
                worker_id,
            )

            for event in (started_event, completed_event):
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

            row.status = completed.status.value
            row.updated_at = completed.updated_at
            row.result = completed.result
            row.error = completed.error

            return ExecutionOutcome.COMPLETED
