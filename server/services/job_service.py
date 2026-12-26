from typing import Any

from sqlalchemy.orm import Session

from server.db.models import Job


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
