import asyncio
from datetime import datetime, timezone

from fastapi.concurrency import run_in_threadpool
from sqlalchemy import select
from sqlalchemy.orm import Session

from server.core.config import settings
from server.db.models import OutboxEvent
from server.db.session import SessionLocal
from server.services.dispatch_service import dispatch_job


def publish_pending_outbox_events(db: Session, batch_size: int = 50) -> list[str]:
    """Publish unpublished outbox_events to Redis Streams.

    Uses partial index `ix_outbox_unpublished` plus FOR UPDATE SKIP LOCKED
    so multiple Squid replicas never fight over the same outbox batch.
    """
    stmt = (
        select(OutboxEvent)
        .where(OutboxEvent.published_at.is_(None))
        .order_by(OutboxEvent.created_at)
        .limit(batch_size)
        .with_for_update(skip_locked=True)
    )
    events = list(db.execute(stmt).scalars().all())
    if not events:
        return []

    published_ids: list[str] = []
    now = datetime.now(timezone.utc)

    for event in events:
        event.publish_attempts += 1
        try:
            if event.event_type == "job.dispatch":
                dispatch_job(str(event.job_id))
            event.published_at = now
            event.last_error = None
            published_ids.append(str(event.id))
        except Exception as exc:
            # Leave published_at=None so the next tick retries automatically.
            event.last_error = f"{type(exc).__name__}: {exc}"

    db.commit()
    return published_ids


def _run_outbox_once() -> None:
    db = SessionLocal()
    try:
        publish_pending_outbox_events(db)
    finally:
        db.close()


async def outbox_dispatcher_loop() -> None:
    """Periodically publish committed outbox events to Redis Streams."""
    while True:
        await asyncio.sleep(settings.outbox_poll_interval_seconds)
        try:
            await run_in_threadpool(_run_outbox_once)
        except Exception as exc:
            print(f"[outbox-dispatcher] Error publishing outbox events: {exc!r}")
