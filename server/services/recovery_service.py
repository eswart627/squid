import asyncio
from datetime import datetime, timedelta, timezone

from fastapi.concurrency import run_in_threadpool
from sqlalchemy import select, update
from sqlalchemy.orm import Session

from server.core.config import settings
from server.db.models import Job, JobAttempt
from server.db.session import SessionLocal
from server.queue.redis_streams import ack_job
from server.services.retry_service import calculate_backoff_seconds
from server.services.webhook_service import enqueue_webhook_delivery

LEASE_EXPIRED_ERROR = "Lease expired (worker presumed dead)"


def recover_expired_leases(db: Session, batch_size: int = 50) -> list[str]:
    """Recover running jobs whose worker lease has expired.

    Uses the partial index `ix_jobs_lease_expired` plus FOR UPDATE SKIP LOCKED
    so multiple Squid replicas never fight over the same expired job.
    """
    now = datetime.now(timezone.utc)
    stmt = (
        select(Job)
        .where(
            Job.status == "running",
            Job.lease_expires_at.is_not(None),
            Job.lease_expires_at <= now,
        )
        .order_by(Job.lease_expires_at)
        .limit(batch_size)
        .with_for_update(skip_locked=True)
    )
    expired_jobs = list(db.execute(stmt).scalars().all())
    if not expired_jobs:
        return []

    recovered_ids: list[str] = []
    old_entry_ids: list[str] = []

    for job in expired_jobs:
        if job.lease_token is not None:
            db.execute(
                update(JobAttempt)
                .where(
                    JobAttempt.job_id == job.id,
                    JobAttempt.lease_token == job.lease_token,
                )
                .values(
                    status="failed",
                    error=LEASE_EXPIRED_ERROR,
                    finished_at=now,
                )
            )

        if job.stream_entry_id:
            old_entry_ids.append(job.stream_entry_id)

        job.error = LEASE_EXPIRED_ERROR
        if job.attempts < job.max_attempts:
            delay = calculate_backoff_seconds(job.attempts)
            job.status = "retry_wait"
            job.next_retry_at = now + timedelta(seconds=delay)
        else:
            job.status = "failed"
            job.next_retry_at = None
            job.completed_at = now
            enqueue_webhook_delivery(db, job, "job.failed")

        job.worker_id = None
        job.lease_token = None
        job.lease_expires_at = None
        job.stream_entry_id = None
        recovered_ids.append(str(job.id))

    db.commit()

    # Clear the crashed workers' orphaned Redis pending entries AFTER Postgres commits.
    for entry_id in old_entry_ids:
        try:
            ack_job(entry_id)
        except Exception as exc:
            print(f"[recovery] Failed to XACK old entry {entry_id}: {exc!r}")

    return recovered_ids


def _run_recovery_once() -> None:
    db = SessionLocal()
    try:
        recover_expired_leases(db)
    finally:
        db.close()


async def recovery_scheduler_loop() -> None:
    """Periodically scan for running jobs whose worker lease has expired."""
    while True:
        await asyncio.sleep(settings.recovery_poll_interval_seconds)
        try:
            await run_in_threadpool(_run_recovery_once)
        except Exception as exc:
            print(f"[recovery-scheduler] Error recovering expired leases: {exc!r}")
