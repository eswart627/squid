from datetime import datetime
from typing import Any
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, status
from pydantic import BaseModel, Field, field_validator
from sqlalchemy.orm import Session

from server.api.schemas import (
    WebhookDeliveryResponse,
    ensure_json_size_limit,
    to_webhook_response,
)
from server.core.config import settings
from server.db.session import get_db
from server.services.job_service import (
    JobNotFoundError,
    create_job,
    get_job,
    list_job_attempts,
    list_job_webhooks,
)

router = APIRouter()


class JobSubmitRequest(BaseModel):
    """Shape of the JSON body a client sends to POST /jobs."""

    task: str = Field(
        ...,
        min_length=1,
        description="Registered task name, e.g. 'orders.generate_invoice'",
    )
    payload: dict[str, Any] = Field(
        default_factory=dict,
        description="JSON input data for the task (limited by max_payload_bytes)",
    )
    max_attempts: int = Field(
        default=3,
        ge=1,
        le=20,
        description="Maximum execution attempts before permanently failing",
    )
    webhook_url: str | None = Field(
        default=None,
        description="Optional HTTP(S) URL notified when the job reaches succeeded/failed",
    )

    @field_validator("webhook_url")
    @classmethod
    def webhook_url_must_be_http(cls, value: str | None) -> str | None:
        if value is None:
            return None
        cleaned = value.strip()
        if not cleaned.startswith(("http://", "https://")):
            raise ValueError("webhook_url must start with http:// or https://")
        return cleaned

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


class JobStatusResponse(BaseModel):
    """Current job state, retry metadata, inline JSON result, and error details."""

    job_id: str
    task: str
    status: str
    attempts: int
    max_attempts: int
    next_retry_at: datetime | None = None
    result: Any | None = None
    error: str | None = None
    created_at: datetime
    completed_at: datetime | None = None


class JobAttemptResponse(BaseModel):
    """History record for a single execution attempt of a job."""

    attempt_number: int
    worker_id: str
    status: str
    error: str | None = None
    started_at: datetime
    finished_at: datetime | None = None


@router.post(
    "/jobs",
    response_model=JobSubmitResponse,
    status_code=status.HTTP_202_ACCEPTED,
)
def submit_job(
    request: JobSubmitRequest,
    db: Session = Depends(get_db),
) -> JobSubmitResponse:
    """Validate and atomically persist a queued job + outbox dispatch event."""
    ensure_json_size_limit(request.payload, settings.max_payload_bytes, "payload")
    job = create_job(
        db=db,
        task_name=request.task,
        payload=request.payload,
        max_attempts=request.max_attempts,
        webhook_url=request.webhook_url,
    )
    return JobSubmitResponse(job_id=str(job.id), status=job.status)


@router.get("/jobs/{job_id}", response_model=JobStatusResponse)
def get_job_endpoint(
    job_id: UUID,
    db: Session = Depends(get_db),
) -> JobStatusResponse:
    """Return live job status, inline JSON result (if succeeded), and error info."""
    try:
        job = get_job(db=db, job_id=job_id)
    except JobNotFoundError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=str(exc),
        ) from exc

    return JobStatusResponse(
        job_id=str(job.id),
        task=job.task_name,
        status=job.status,
        attempts=job.attempts,
        max_attempts=job.max_attempts,
        next_retry_at=job.next_retry_at,
        result=job.result,
        error=job.error,
        created_at=job.created_at,
        completed_at=job.completed_at,
    )


@router.get("/jobs/{job_id}/attempts", response_model=list[JobAttemptResponse])
def list_job_attempts_endpoint(
    job_id: UUID,
    db: Session = Depends(get_db),
) -> list[JobAttemptResponse]:
    """Return every recorded execution attempt for a job, oldest first."""
    try:
        attempts = list_job_attempts(db=db, job_id=job_id)
    except JobNotFoundError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=str(exc),
        ) from exc

    return [
        JobAttemptResponse(
            attempt_number=attempt.attempt_number,
            worker_id=attempt.worker_id,
            status=attempt.status,
            error=attempt.error,
            started_at=attempt.started_at,
            finished_at=attempt.finished_at,
        )
        for attempt in attempts
    ]


@router.get("/jobs/{job_id}/webhooks", response_model=list[WebhookDeliveryResponse])
def list_job_webhooks_endpoint(
    job_id: UUID,
    db: Session = Depends(get_db),
) -> list[WebhookDeliveryResponse]:
    """Return every webhook delivery recorded for a job, oldest first."""
    try:
        deliveries = list_job_webhooks(db=db, job_id=job_id)
    except JobNotFoundError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=str(exc),
        ) from exc

    return [to_webhook_response(d) for d in deliveries]
