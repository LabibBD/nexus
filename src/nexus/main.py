from fastapi import FastAPI

from nexus.api.jobs import router as jobs_router
from nexus.repositories.jobs import InMemoryJobRepository, JobRepository
from nexus.services.jobs import JobService


def create_app(repository: JobRepository | None = None) -> FastAPI:
    app = FastAPI(
        title="NEXUS",
        description="Distributed Task Processing Platform",
        version="0.1.0",
    )

    if repository is None:
        repository = InMemoryJobRepository()

    app.state.job_service = JobService(repository)

    @app.get("/health", tags=["System"])
    def health_check() -> dict[str, str]:
        return {
            "status": "ok",
            "service": "nexus",
        }

    app.include_router(jobs_router)

    return app


app = create_app()
