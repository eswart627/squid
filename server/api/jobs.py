from typing import Any
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, status
from pydantic import BaseModel, Field, field_validator
from sqlalchemy.orm import Session

from server.db.session import get_db
from server.services.dispatch_service import dispatch_job
from server.services.job_service import (
    JobNotClaimableError,
    JobNotFoundError,
    claim_job,
    create_job,
)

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
    """Shape of the JSON body Squid returns when a job is accepted."""

    job_id: str
    status: str


class JobClaimRequest(BaseModel):
    """Shape of the JSON body a worker sends to claim a job."""

    worker_id: str = Field(..., min_length=1, description="Unique worker identifier")

    @field_validator("worker_id")
    @classmethod
    def worker_id_must_not_be_blank(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("worker_id must not be blank")
        return cleaned


class JobClaimResponse(BaseModel):
    """Job details and lease token returned to the claiming worker."""

    job_id: str
    task: str
    payload: dict[str, Any]
    lease_token: str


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


@router.post("/jobs/{job_id}/claim", response_model=JobClaimResponse)
def claim_job_endpoint(
    job_id: UUID,
    request: JobClaimRequest,
    db: Session = Depends(get_db),
) -> JobClaimResponse:
    """Atomically claim a queued job on behalf of a worker."""
    try:
        job = claim_job(db=db, job_id=job_id, worker_id=request.worker_id)
    except JobNotFoundError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=str(exc),
        ) from exc
    except JobNotClaimableError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=str(exc),
        ) from exc

    return JobClaimResponse(
        job_id=str(job.id),
        task=job.task_name,
        payload=job.payload,
        lease_token=str(job.lease_token),
    )
