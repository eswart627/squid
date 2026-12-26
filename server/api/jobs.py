from typing import Any

from fastapi import APIRouter, Depends, status
from pydantic import BaseModel, Field, field_validator
from sqlalchemy.orm import Session

from server.db.session import get_db
from server.services.dispatch_service import dispatch_job
from server.services.job_service import create_job

router = APIRouter()


class JobSubmitRequest(BaseModel):
    """Shape of the JSON body a client must send to POST /jobs."""

    task: str = Field(
        ...,
        min_length=1,
        description="Registered task name, e.g. 'orders.generate_invoice'",
    )
    payload: dict[str, Any] = Field(
        default_factory=dict,
        description="JSON input data for the task",
    )

    @field_validator("task")
    @classmethod
    def task_must_not_be_blank(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("task must not be blank")
        return cleaned


class JobSubmitResponse(BaseModel):
    """Shape of the JSON body Relay returns when a job is accepted."""

    job_id: str
    status: str


@router.post(
    "/jobs",
    response_model=JobSubmitResponse,
    status_code=status.HTTP_202_ACCEPTED,
)
def submit_job(
    request: JobSubmitRequest,
    db: Session = Depends(get_db),
) -> JobSubmitResponse:
    """Validate, persist, and dispatch a new queued background job."""
    # Step 1: Persist durably in PostgreSQL first.
    job = create_job(db=db, task_name=request.task, payload=request.payload)
    # Step 2: Publish only job_id to Redis Streams (note: dual-write gap fixed in Stage 9).
    dispatch_job(str(job.id))
    return JobSubmitResponse(job_id=str(job.id), status=job.status)
