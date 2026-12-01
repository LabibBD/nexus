from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

from nexus.api.jobs import router as jobs_router
from nexus.db.session import build_engine, build_session_factory, configured_database_url
from nexus.repositories.jobs import InMemoryJobRepository, JobRepository
from nexus.repositories.postgres import PostgresJobRepository
from nexus.services.jobs import JobService


def create_app(
    repository: JobRepository | None = None,
    *,
    database_url: str | None = None,
) -> FastAPI:
    if repository is not None and database_url is not None:
        raise ValueError("Specify either repository or database_url")

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        if database_url is None:
            yield
            return

        engine = build_engine(database_url)

        try:
            with engine.connect() as connection:
                connection.execute(text("SELECT 1 FROM jobs LIMIT 0"))

            app.state.engine = engine
            app.state.job_service = JobService(PostgresJobRepository(build_session_factory(engine)))

            yield
        finally:
            engine.dispose()

    app = FastAPI(
        title="NEXUS",
        description="Distributed Task Processing Platform",
        version="0.1.0",
        lifespan=lifespan,
    )

    if database_url is None:
        if repository is None:
            repository = InMemoryJobRepository()

        app.state.job_service = JobService(repository)

    @app.get("/health", tags=["System"])
    def health_check() -> dict[str, str]:
        return {
            "status": "ok",
            "service": "nexus",
        }

    @app.get("/ready", tags=["System"])
    def readiness_check() -> dict[str, str]:
        if database_url is not None:
            try:
                with app.state.engine.connect() as connection:
                    connection.execute(text("SELECT 1"))
            except SQLAlchemyError as exc:
                raise HTTPException(status_code=503, detail="Database unavailable") from exc
        return {"status": "ready"}

    app.include_router(jobs_router)

    return app


def create_postgres_app() -> FastAPI:
    database_url = configured_database_url()

    if not database_url:
        raise RuntimeError("NEXUS_DATABASE_URL is not configured")

    return create_app(database_url=database_url)


app = create_app()
