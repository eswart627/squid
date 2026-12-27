import asyncio
from datetime import datetime
from typing import Any
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Response, status
from fastapi.concurrency import run_in_threadpool
from pydantic import BaseModel, Field, field_validator
from sqlalchemy.orm import Session

from server.core.config import settings
from server.db.models import Job
from server.db.session import SessionLocal, get_db
from server.queue.redis_streams import ack_job, ensure_consumer_group, read_next_job
from server.services.dispatch_service import dispatch_job
from server.services.job_service import (
    JobLeaseError,
    JobNotClaimableError,
    JobNotFoundError,
    claim_job,
    complete_job,
    create_job,
    fail_job,
    get_job,
    heartbeat_job,
    list_job_attempts,
)
from server.storage.s3 import (
    create_presigned_download_url,
    create_presigned_upload_url,
    get_object_size,
    result_object_key,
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
        description="Small JSON input data for the task",
    )
    payload_key: str | None = Field(
        default=None,
        description="Optional MinIO/S3 object key for a large input uploaded via /artifacts/upload-url",
    )
    max_attempts: int = Field(
        default=3,
        ge=1,
        le=20,
        description="Maximum execution attempts before permanently failing",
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


class WorkerPollRequest(BaseModel):
    """Request body sent by a worker long-polling POST /workers/poll."""

    worker_id: str = Field(..., min_length=1, description="Unique worker identifier")
    wait_seconds: int = Field(
        default=5,
        ge=1,
        le=30,
        description="Maximum seconds to wait for a job before returning 204",
    )

    @field_validator("worker_id")
    @classmethod
    def worker_id_must_not_be_blank(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("worker_id must not be blank")
        return cleaned


class JobClaimRequest(BaseModel):
    """Shape of the JSON body a worker sends to claim a specific job."""

    worker_id: str = Field(..., min_length=1, description="Unique worker identifier")

    @field_validator("worker_id")
    @classmethod
    def worker_id_must_not_be_blank(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("worker_id must not be blank")
        return cleaned


class JobClaimResponse(BaseModel):
    """Job details, lease token, and presigned artifact URLs for the worker."""

    job_id: str
    task: str
    payload: dict[str, Any]
    payload_download_url: str | None = None
    lease_token: str
    lease_expires_at: datetime | None = None
    lease_duration_seconds: int
    result_key: str
    result_upload_url: str


class JobHeartbeatRequest(BaseModel):
    """Heartbeat sent by a worker to extend its active lease."""

    lease_token: UUID


class JobHeartbeatResponse(BaseModel):
    """Updated lease deadline returned after a successful heartbeat."""

    job_id: str
    lease_expires_at: datetime


class JobCompleteRequest(BaseModel):
    """Report sent by a worker when a task succeeds (result_key is optional for None returns)."""

    lease_token: UUID
    result_key: str | None = Field(default=None, min_length=1)


class JobStatusResponse(BaseModel):
    """Current job state, retry metadata, error details, and fresh presigned result URL."""

    job_id: str
    task: str
    status: str
    attempts: int
    max_attempts: int
    next_retry_at: datetime | None = None
    result_key: str | None = None
    result_size_bytes: int | None = None
    result_download_url: str | None = None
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


class JobFailRequest(BaseModel):
    """Report sent by a worker when a task fails."""

    lease_token: UUID
    error: str = Field(..., min_length=1, description="Failure reason or exception text")
    retryable: bool = Field(
        default=True,
        description="Whether Squid should schedule a retry if attempts remain",
    )

    @field_validator("error")
    @classmethod
    def error_must_not_be_blank(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("error must not be blank")
        return cleaned


class JobTransitionResponse(BaseModel):
    """Updated job status returned after complete/fail transitions."""

    job_id: str
    status: str


def _build_claim_response(job: Job) -> JobClaimResponse:
    payload_download_url = None
    if job.payload_key:
        payload_download_url = create_presigned_download_url(
            settings.s3_inputs_bucket,
            job.payload_key,
        )
    res_key = result_object_key(str(job.id), str(job.lease_token))
    res_upload_url = create_presigned_upload_url(
        settings.s3_results_bucket,
        res_key,
        content_type="application/json",
    )
    return JobClaimResponse(
        job_id=str(job.id),
        task=job.task_name,
        payload=job.payload,
        payload_download_url=payload_download_url,
        lease_token=str(job.lease_token),
        lease_expires_at=job.lease_expires_at,
        lease_duration_seconds=settings.lease_duration_seconds,
        result_key=res_key,
        result_upload_url=res_upload_url,
    )


def _claim_from_poll(job_id: UUID, worker_id: str, entry_id: str) -> JobClaimResponse:
    db = SessionLocal()
    try:
        job = claim_job(
            db=db,
            job_id=job_id,
            worker_id=worker_id,
            stream_entry_id=entry_id,
        )
        return _build_claim_response(job)
    finally:
        db.close()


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
    job = create_job(
        db=db,
        task_name=request.task,
        payload=request.payload,
        payload_key=request.payload_key,
        max_attempts=request.max_attempts,
    )
    # Note: direct dispatch has a dual-write gap fixed by the transactional outbox in Stage 9.
    dispatch_job(str(job.id))
    return JobSubmitResponse(job_id=str(job.id), status=job.status)


@router.get("/jobs/{job_id}", response_model=JobStatusResponse)
def get_job_endpoint(
    job_id: UUID,
    db: Session = Depends(get_db),
) -> JobStatusResponse:
    """Return live job status, error info, and a fresh presigned result URL if succeeded."""
    try:
        job = get_job(db=db, job_id=job_id)
    except JobNotFoundError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=str(exc),
        ) from exc

    download_url = None
    if job.status == "succeeded" and job.result_key:
        download_url = create_presigned_download_url(
            settings.s3_results_bucket,
            job.result_key,
        )

    return JobStatusResponse(
        job_id=str(job.id),
        task=job.task_name,
        status=job.status,
        attempts=job.attempts,
        max_attempts=job.max_attempts,
        next_retry_at=job.next_retry_at,
        result_key=job.result_key,
        result_size_bytes=job.result_size_bytes,
        result_download_url=download_url,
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


@router.post(
    "/workers/poll",
    response_model=JobClaimResponse,
    responses={204: {"description": "No job available before timeout"}},
)
async def poll_next_job(request: WorkerPollRequest) -> JobClaimResponse | Response:
    """Asynchronously wait on Redis Streams and atomically claim the next job.

    Using `async def` + `redis.asyncio` holds zero threads and zero Postgres
    connections while workers sit idle waiting for work.
    """
    await ensure_consumer_group()
    deadline = asyncio.get_running_loop().time() + request.wait_seconds

    while True:
        remaining_ms = int((deadline - asyncio.get_running_loop().time()) * 1000)
        if remaining_ms <= 0:
            return Response(status_code=status.HTTP_204_NO_CONTENT)

        entry = await read_next_job(request.worker_id, block_ms=remaining_ms)
        if entry is None:
            return Response(status_code=status.HTTP_204_NO_CONTENT)

        entry_id, fields = entry
        raw_job_id = fields.get("job_id")
        if not raw_job_id:
            await run_in_threadpool(ack_job, entry_id)
            continue

        try:
            job_id = UUID(raw_job_id)
        except ValueError:
            await run_in_threadpool(ack_job, entry_id)
            continue

        try:
            return await run_in_threadpool(
                _claim_from_poll,
                job_id,
                request.worker_id,
                entry_id,
            )
        except (JobNotFoundError, JobNotClaimableError):
            await run_in_threadpool(ack_job, entry_id)
            continue


@router.post("/jobs/{job_id}/claim", response_model=JobClaimResponse)
def claim_job_endpoint(
    job_id: UUID,
    request: JobClaimRequest,
    db: Session = Depends(get_db),
) -> JobClaimResponse:
    """Atomically claim a specific queued job by ID (useful for testing/direct claims)."""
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

    return _build_claim_response(job)


@router.post("/jobs/{job_id}/heartbeat", response_model=JobHeartbeatResponse)
def heartbeat_job_endpoint(
    job_id: UUID,
    request: JobHeartbeatRequest,
    db: Session = Depends(get_db),
) -> JobHeartbeatResponse:
    """Extend a running job's lease deadline if the worker holds the valid lease."""
    try:
        job = heartbeat_job(db=db, job_id=job_id, lease_token=request.lease_token)
    except JobNotFoundError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=str(exc),
        ) from exc
    except JobLeaseError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=str(exc),
        ) from exc

    return JobHeartbeatResponse(
        job_id=str(job.id),
        lease_expires_at=job.lease_expires_at,
    )


@router.post("/jobs/{job_id}/complete", response_model=JobTransitionResponse)
def complete_job_endpoint(
    job_id: UUID,
    request: JobCompleteRequest,
    db: Session = Depends(get_db),
) -> JobTransitionResponse:
    """Verify optional result artifact in MinIO/S3, commit Postgres, then XACK."""
    size_bytes: int | None = None
    if request.result_key is not None:
        expected_key = result_object_key(str(job_id), str(request.lease_token))
        if request.result_key != expected_key:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=f"result_key does not match expected key '{expected_key}'",
            )

        size_bytes = get_object_size(settings.s3_results_bucket, request.result_key)
        if size_bytes is None:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=f"Result object '{request.result_key}' was not found in storage",
            )

    try:
        job = complete_job(
            db=db,
            job_id=job_id,
            lease_token=request.lease_token,
            result_key=request.result_key,
            result_size_bytes=size_bytes,
        )
    except JobNotFoundError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=str(exc),
        ) from exc
    except JobLeaseError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=str(exc),
        ) from exc

    # Acknowledge Redis ONLY after PostgreSQL durably commits completion.
    if job.stream_entry_id:
        ack_job(job.stream_entry_id)

    return JobTransitionResponse(job_id=str(job.id), status=job.status)


@router.post("/jobs/{job_id}/fail", response_model=JobTransitionResponse)
def fail_job_endpoint(
    job_id: UUID,
    request: JobFailRequest,
    db: Session = Depends(get_db),
) -> JobTransitionResponse:
    """Persist a job error if the lease matches, commit Postgres, then XACK."""
    try:
        job = fail_job(
            db=db,
            job_id=job_id,
            lease_token=request.lease_token,
            error=request.error,
            retryable=request.retryable,
        )
    except JobNotFoundError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=str(exc),
        ) from exc
    except JobLeaseError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=str(exc),
        ) from exc

    # Acknowledge Redis ONLY after PostgreSQL durably commits failure.
    if job.stream_entry_id:
        ack_job(job.stream_entry_id)

    return JobTransitionResponse(job_id=str(job.id), status=job.status)
