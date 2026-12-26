from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import update
from sqlalchemy.orm import Session

from server.db.models import Job


class JobNotFoundError(Exception):
    """Raised when a job ID does not exist in PostgreSQL."""


class JobNotClaimableError(Exception):
    """Raised when a job exists but is not in a claimable ('queued') state."""


def create_job(db: Session, task_name: str, payload: dict[str, Any]) -> Job:
    """Create a new queued job row and persist it in PostgreSQL."""
    job = Job(
        task_name=task_name,
        payload=payload,
        status="queued",
    )
    db.add(job)
    db.commit()
    db.refresh(job)
    return job


def claim_job(db: Session, job_id: UUID, worker_id: str) -> Job:
    """Atomically claim a queued job for a worker and issue a new lease token.

    Using a conditional UPDATE lets PostgreSQL guarantee that two workers
    racing for the same job can never both claim it.
    """
    lease_token = uuid4()
    stmt = (
        update(Job)
        .where(Job.id == job_id, Job.status == "queued")
        .values(
            status="running",
            worker_id=worker_id,
            lease_token=lease_token,
        )
        .returning(Job)
    )
    job = db.execute(stmt).scalar_one_or_none()
    if job is not None:
        db.commit()
        return job

    existing = db.get(Job, job_id)
    if existing is None:
        raise JobNotFoundError(f"Job {job_id} not found")
    raise JobNotClaimableError(
        f"Job {job_id} cannot be claimed (current status: {existing.status})"
    )
