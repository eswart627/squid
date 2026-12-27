import asyncio
import random
from datetime import datetime, timezone

from fastapi.concurrency import run_in_threadpool
from sqlalchemy import select
from sqlalchemy.orm import Session

from server.core.config import settings
from server.db.models import Job
from server.db.session import SessionLocal
from server.services.dispatch_service import dispatch_job


def calculate_backoff_seconds(attempt_number: int) -> float:
    """Compute exponential backoff with equal jitter (0.5x to 1.0x base delay)."""
    base = min(
        settings.retry_max_delay_seconds,
        settings.retry_base_delay_seconds * (2 ** max(0, attempt_number - 1)),
    )
    return random.uniform(base * 0.5, base)


def requeue_due_retries(db: Session, batch_size: int = 50) -> list[str]:
    """Move due retry_wait jobs back to queued and dispatch fresh Redis entries.

    Uses the partial index `ix_jobs_retry_due` plus FOR UPDATE SKIP LOCKED so
    multiple Squid server replicas never double-dispatch the same retry.
    """
    now = datetime.now(timezone.utc)
    stmt = (
        select(Job)
        .where(Job.status == "retry_wait", Job.next_retry_at <= now)
        .order_by(Job.next_retry_at)
        .limit(batch_size)
        .with_for_update(skip_locked=True)
    )
    due_jobs = list(db.execute(stmt).scalars().all())
    if not due_jobs:
        return []

    job_ids: list[str] = []
    for job in due_jobs:
        job.status = "queued"
        job.next_retry_at = None
        job.worker_id = None
        job.lease_token = None
        job.stream_entry_id = None
        job_ids.append(str(job.id))

    db.commit()

    # Note: direct dispatch has a dual-write gap closed by Stage 9's outbox.
    for job_id in job_ids:
        dispatch_job(job_id)

    return job_ids


def _run_requeue_once() -> None:
    db = SessionLocal()
    try:
        requeue_due_retries(db)
    finally:
        db.close()


async def retry_scheduler_loop() -> None:
    """Periodically check PostgreSQL for retry_wait jobs whose timer has elapsed."""
    while True:
        await asyncio.sleep(settings.retry_poll_interval_seconds)
        try:
            await run_in_threadpool(_run_requeue_once)
        except Exception as exc:
            print(f"[retry-scheduler] Error requeuing due retries: {exc!r}")
