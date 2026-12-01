from datetime import datetime
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

from nexus.domain.jobs import JobStatus, TaskType


class JobCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    task_type: TaskType
    input_text: str = Field(min_length=1, max_length=65536)


class JobResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    task_type: TaskType
    status: JobStatus
    created_at: datetime
    updated_at: datetime
    result: str | None
    error: str | None
