from datetime import datetime, timedelta, timezone
from typing import Any, NoReturn
from uuid import UUID, uuid4

from sqlalchemy import select, update
from sqlalchemy.orm import Session

from server.core.config import settings
from server.db.models import Job, JobAttempt, OutboxEvent, WebhookDelivery
from server.services.retry_service import calculate_backoff_seconds
from server.services.webhook_service import enqueue_webhook_delivery


class JobNotFoundError(Exception):
    """Raised when a job ID does not exist in PostgreSQL."""


class JobNotClaimableError(Exception):
    """Raised when a job exists but is not in a claimable ('queued') state."""


class JobLeaseError(Exception):
    """Raised when a completion/failure report has an invalid lease or job state."""


def create_job(
    db: Session,
    task_name: str,
    payload: dict[str, Any],
    payload_key: str | None = None,
    max_attempts: int = 3,
    webhook_url: str | None = None,
) -> Job:
    """Create a queued job and its outbox dispatch event in one transaction."""
    job_id = uuid4()
    job = Job(
        id=job_id,
        task_name=task_name,
        payload=payload,
        payload_key=payload_key,
        status="queued",
        attempts=0,
        max_attempts=max_attempts,
        webhook_url=webhook_url,
    )
    outbox = OutboxEvent(event_type="job.dispatch", job_id=job_id)
    db.add(job)
    db.add(outbox)
    db.commit()
    db.refresh(job)
    return job


def get_job(db: Session, job_id: UUID) -> Job:
    """Fetch a job record by ID or raise JobNotFoundError."""
    job = db.get(Job, job_id)
    if job is None:
        raise JobNotFoundError(f"Job {job_id} not found")
    return job


def list_job_attempts(db: Session, job_id: UUID) -> list[JobAttempt]:
    """Return all recorded execution attempts for a job, oldest first."""
    get_job(db, job_id)
    stmt = (
        select(JobAttempt)
        .where(JobAttempt.job_id == job_id)
        .order_by(JobAttempt.attempt_number)
    )
    return list(db.execute(stmt).scalars().all())


def list_job_webhooks(db: Session, job_id: UUID) -> list[WebhookDelivery]:
    """Return all recorded webhook deliveries for a job, oldest first."""
    get_job(db, job_id)
    stmt = (
        select(WebhookDelivery)
        .where(WebhookDelivery.job_id == job_id)
        .order_by(WebhookDelivery.created_at)
    )
    return list(db.execute(stmt).scalars().all())


def claim_job(
    db: Session,
    job_id: UUID,
    worker_id: str,
    stream_entry_id: str | None = None,
) -> Job:
    """Atomically claim a queued job, increment attempts, and record a JobAttempt.

    Using a conditional UPDATE lets PostgreSQL guarantee that two workers
    racing for the same job can never both claim it.
    """
    now = datetime.now(timezone.utc)
    lease_token = uuid4()
    lease_expires_at = now + timedelta(seconds=settings.lease_duration_seconds)
    values: dict[str, Any] = {
        "status": "running",
        "attempts": Job.attempts + 1,
        "next_retry_at": None,
        "worker_id": worker_id,
        "lease_token": lease_token,
        "lease_expires_at": lease_expires_at,
    }
    if stream_entry_id is not None:
        values["stream_entry_id"] = stream_entry_id

    stmt = (
        update(Job)
        .where(Job.id == job_id, Job.status == "queued")
        .values(**values)
        .returning(Job)
    )
    job = db.execute(stmt).scalar_one_or_none()
    if job is not None:
        attempt = JobAttempt(
            job_id=job.id,
            attempt_number=job.attempts,
            worker_id=worker_id,
            lease_token=lease_token,
            status="running",
            started_at=now,
        )
        db.add(attempt)
        db.commit()
        db.refresh(job)
        return job

    existing = db.get(Job, job_id)
    if existing is None:
        raise JobNotFoundError(f"Job {job_id} not found")
    raise JobNotClaimableError(
        f"Job {job_id} cannot be claimed (current status: {existing.status})"
    )


def _raise_missing_or_lease_error(db: Session, job_id: UUID, action: str) -> NoReturn:
    existing = db.get(Job, job_id)
    if existing is None:
        raise JobNotFoundError(f"Job {job_id} not found")
    if existing.status != "running":
        raise JobLeaseError(
            f"Job {job_id} cannot be marked {action} (current status: {existing.status})"
        )
    raise JobLeaseError(f"Invalid lease_token for job {job_id}")


def heartbeat_job(db: Session, job_id: UUID, lease_token: UUID) -> Job:
    """Extend a running job's lease deadline if the worker holds the valid lease."""
    now = datetime.now(timezone.utc)
    new_expiry = now + timedelta(seconds=settings.lease_duration_seconds)
    stmt = (
        update(Job)
        .where(
            Job.id == job_id,
            Job.status == "running",
            Job.lease_token == lease_token,
        )
        .values(lease_expires_at=new_expiry)
        .returning(Job)
    )
    job = db.execute(stmt).scalar_one_or_none()
    if job is not None:
        db.commit()
        db.refresh(job)
        return job

    _raise_missing_or_lease_error(db, job_id, action="heartbeated")


def complete_job(
    db: Session,
    job_id: UUID,
    lease_token: UUID,
    result_key: str | None = None,
    result_size_bytes: int | None = None,
) -> Job:
    """Mark a running job and its active attempt as succeeded."""
    now = datetime.now(timezone.utc)
    stmt = (
        update(Job)
        .where(
            Job.id == job_id,
            Job.status == "running",
            Job.lease_token == lease_token,
        )
        .values(
            status="succeeded",
            next_retry_at=None,
            lease_expires_at=None,
            result_key=result_key,
            result_size_bytes=result_size_bytes,
            error=None,
            completed_at=now,
        )
        .returning(Job)
    )
    job = db.execute(stmt).scalar_one_or_none()
    if job is not None:
        db.execute(
            update(JobAttempt)
            .where(
                JobAttempt.job_id == job_id,
                JobAttempt.lease_token == lease_token,
            )
            .values(status="succeeded", finished_at=now)
        )
        enqueue_webhook_delivery(db, job, "job.succeeded")
        db.commit()
        db.refresh(job)
        return job

    _raise_missing_or_lease_error(db, job_id, action="succeeded")


def fail_job(
    db: Session,
    job_id: UUID,
    lease_token: UUID,
    error: str,
    retryable: bool = True,
) -> Job:
    """Record a failed attempt, then schedule retry_wait or mark failed permanently."""
    now = datetime.now(timezone.utc)
    stmt = select(Job).where(Job.id == job_id).with_for_update()
    job = db.execute(stmt).scalar_one_or_none()
    if job is None:
        raise JobNotFoundError(f"Job {job_id} not found")
    if job.status != "running":
        raise JobLeaseError(
            f"Job {job_id} cannot be marked failed (current status: {job.status})"
        )
    if job.lease_token != lease_token:
        raise JobLeaseError(f"Invalid lease_token for job {job_id}")

    db.execute(
        update(JobAttempt)
        .where(
            JobAttempt.job_id == job_id,
            JobAttempt.lease_token == lease_token,
        )
        .values(status="failed", error=error, finished_at=now)
    )

    job.error = error
    job.lease_expires_at = None
    if retryable and job.attempts < job.max_attempts:
        delay = calculate_backoff_seconds(job.attempts)
        job.status = "retry_wait"
        job.next_retry_at = now + timedelta(seconds=delay)
    else:
        job.status = "failed"
        job.next_retry_at = None
        job.completed_at = now
        enqueue_webhook_delivery(db, job, "job.failed")

    db.commit()
    db.refresh(job)
    return job
