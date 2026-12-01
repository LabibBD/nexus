from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, Request

from nexus.api.schemas import JobCreate, JobResponse
from nexus.services.jobs import JobNotFoundError, JobService

router = APIRouter(prefix="/api/v1/jobs", tags=["Jobs"])


def get_job_service(request: Request) -> JobService:
    return request.app.state.job_service


JobServiceDependency = Annotated[JobService, Depends(get_job_service)]


@router.post("", status_code=201)
def submit_job(
    payload: JobCreate,
    service: JobServiceDependency,
) -> JobResponse:
    job = service.submit(payload.task_type, payload.input_text)
    return JobResponse.model_validate(job)


@router.get("/{job_id}")
def get_job(
    job_id: UUID,
    service: JobServiceDependency,
) -> JobResponse:
    try:
        job = service.get(job_id)
    except JobNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc

    return JobResponse.model_validate(job)


@router.get("")
def list_jobs(
    service: JobServiceDependency,
    limit: Annotated[int, Query(ge=1, le=100)] = 50,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> list[JobResponse]:
    jobs = service.list_jobs(limit, offset)
    return [JobResponse.model_validate(job) for job in jobs]
