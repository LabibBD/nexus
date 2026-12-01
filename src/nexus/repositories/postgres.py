from uuid import UUID

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session, sessionmaker

from nexus.db.models import JobRow, OutboxRow
from nexus.domain.jobs import Job, JobStatus, TaskType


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
