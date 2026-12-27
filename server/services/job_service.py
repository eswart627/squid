from datetime import datetime, timezone
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import update
from sqlalchemy.orm import Session

from server.db.models import Job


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
) -> Job:
    """Create a new queued job row and persist it in PostgreSQL."""
    job = Job(
        task_name=task_name,
        payload=payload,
        payload_key=payload_key,
        status="queued",
    )
    db.add(job)
    db.commit()
    db.refresh(job)
    return job


def claim_job(
    db: Session,
    job_id: UUID,
    worker_id: str,
    stream_entry_id: str | None = None,
) -> Job:
    """Atomically claim a queued job for a worker and issue a new lease token.

    Using a conditional UPDATE lets PostgreSQL guarantee that two workers
    racing for the same job can never both claim it.
    """
    lease_token = uuid4()
    values: dict[str, Any] = {
        "status": "running",
        "worker_id": worker_id,
        "lease_token": lease_token,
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
        db.commit()
        db.refresh(job)
        return job

    existing = db.get(Job, job_id)
    if existing is None:
        raise JobNotFoundError(f"Job {job_id} not found")
    raise JobNotClaimableError(
        f"Job {job_id} cannot be claimed (current status: {existing.status})"
    )


def _raise_missing_or_lease_error(db: Session, job_id: UUID, action: str) -> None:
    existing = db.get(Job, job_id)
    if existing is None:
        raise JobNotFoundError(f"Job {job_id} not found")
    if existing.status != "running":
        raise JobLeaseError(
            f"Job {job_id} cannot be marked {action} (current status: {existing.status})"
        )
    raise JobLeaseError(f"Invalid lease_token for job {job_id}")


def complete_job(
    db: Session,
    job_id: UUID,
    lease_token: UUID,
    result_key: str,
    result_size_bytes: int,
) -> Job:
    """Mark a running job as succeeded and store its object storage reference."""
    stmt = (
        update(Job)
        .where(
            Job.id == job_id,
            Job.status == "running",
            Job.lease_token == lease_token,
        )
        .values(
            status="succeeded",
            result_key=result_key,
            result_size_bytes=result_size_bytes,
            error=None,
            completed_at=datetime.now(timezone.utc),
        )
        .returning(Job)
    )
    job = db.execute(stmt).scalar_one_or_none()
    if job is not None:
        db.commit()
        db.refresh(job)
        return job

    _raise_missing_or_lease_error(db, job_id, action="succeeded")


def fail_job(db: Session, job_id: UUID, lease_token: UUID, error: str) -> Job:
    """Mark a running job as failed only if the worker holds the valid lease.

    In Stage 7, this will schedule retries with exponential backoff instead of
    moving straight to 'failed' when attempts remain.
    """
    stmt = (
        update(Job)
        .where(
            Job.id == job_id,
            Job.status == "running",
            Job.lease_token == lease_token,
        )
        .values(
            status="failed",
            error=error,
            completed_at=datetime.now(timezone.utc),
        )
        .returning(Job)
    )
    job = db.execute(stmt).scalar_one_or_none()
    if job is not None:
        db.commit()
        db.refresh(job)
        return job

    _raise_missing_or_lease_error(db, job_id, action="failed")
