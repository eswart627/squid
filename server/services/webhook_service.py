import asyncio
import hashlib
import hmac
import json
from datetime import datetime, timedelta, timezone
from uuid import UUID, uuid4

import httpx
from fastapi.concurrency import run_in_threadpool
from sqlalchemy import select
from sqlalchemy.orm import Session

from server.core.config import settings
from server.db.models import Job, WebhookDelivery
from server.db.session import SessionLocal
from server.services.retry_service import calculate_backoff_seconds
from server.storage.s3 import create_presigned_download_url


class WebhookNotFoundError(Exception):
    """Raised when a webhook delivery ID does not exist."""


class WebhookNotRetryableError(Exception):
    """Raised when attempting to manually replay an already-delivered webhook."""


def sign_webhook_payload(secret: str, timestamp: str, raw_body: bytes) -> str:
    """Compute HMAC-SHA256 signature over '<timestamp>.<raw_body>'."""
    signed = f"{timestamp}.".encode("utf-8") + raw_body
    digest = hmac.new(secret.encode("utf-8"), signed, hashlib.sha256).hexdigest()
    return f"sha256={digest}"


def enqueue_webhook_delivery(
    db: Session,
    job: Job,
    event_type: str,
) -> WebhookDelivery | None:
    """Stage a WebhookDelivery row in the caller's open Postgres transaction.

    Does NOT commit — the caller commits job state + webhook row atomically so
    terminal events can never be silently lost.
    """
    if not job.webhook_url:
        return None

    delivery_id = uuid4()
    now = datetime.now(timezone.utc)
    payload = {
        "event_id": str(delivery_id),
        "event": event_type,
        "job_id": str(job.id),
        "task": job.task_name,
        "status": job.status,
        "result_key": job.result_key,
        "result_size_bytes": job.result_size_bytes,
        "error": job.error,
        "completed_at": job.completed_at.isoformat() if job.completed_at else None,
    }
    delivery = WebhookDelivery(
        id=delivery_id,
        job_id=job.id,
        event_type=event_type,
        target_url=job.webhook_url,
        payload=payload,
        status="pending",
        attempts=0,
        max_attempts=settings.webhook_max_attempts,
        next_attempt_at=now,
        created_at=now,
    )
    db.add(delivery)
    return delivery


def deliver_due_webhooks(db: Session, batch_size: int = 20) -> list[str]:
    """Deliver pending webhook events whose next_attempt_at has elapsed."""
    now = datetime.now(timezone.utc)
    stmt = (
        select(WebhookDelivery)
        .where(
            WebhookDelivery.status == "pending",
            WebhookDelivery.next_attempt_at <= now,
        )
        .order_by(WebhookDelivery.next_attempt_at)
        .limit(batch_size)
        .with_for_update(skip_locked=True)
    )
    deliveries = list(db.execute(stmt).scalars().all())
    if not deliveries:
        return []

    delivered_ids: list[str] = []
    with httpx.Client(timeout=settings.webhook_timeout_seconds) as http:
        for delivery in deliveries:
            delivery.attempts += 1
            body = dict(delivery.payload)
            result_key = body.get("result_key")
            body["result_download_url"] = (
                create_presigned_download_url(settings.s3_results_bucket, result_key)
                if result_key
                else None
            )
            raw_body = json.dumps(body).encode("utf-8")
            timestamp = str(int(datetime.now(timezone.utc).timestamp()))
            signature = sign_webhook_payload(
                settings.webhook_signing_secret,
                timestamp,
                raw_body,
            )
            headers = {
                "Content-Type": "application/json",
                "X-Squid-Event-Id": str(delivery.id),
                "X-Squid-Event": delivery.event_type,
                "X-Squid-Timestamp": timestamp,
                "X-Squid-Signature": signature,
            }

            try:
                response = http.post(
                    delivery.target_url,
                    content=raw_body,
                    headers=headers,
                )
                delivery.last_status_code = response.status_code
                if 200 <= response.status_code < 300:
                    delivery.status = "delivered"
                    delivery.delivered_at = datetime.now(timezone.utc)
                    delivery.last_error = None
                    delivered_ids.append(str(delivery.id))
                    continue
                delivery.last_error = f"HTTP {response.status_code}"
            except Exception as exc:
                delivery.last_status_code = None
                delivery.last_error = f"{type(exc).__name__}: {exc}"

            if delivery.attempts < delivery.max_attempts:
                delay = calculate_backoff_seconds(delivery.attempts)
                delivery.next_attempt_at = datetime.now(timezone.utc) + timedelta(
                    seconds=delay
                )
            else:
                delivery.status = "failed"

    db.commit()
    return delivered_ids


def retry_webhook_delivery(db: Session, delivery_id: UUID) -> WebhookDelivery:
    """Reset a failed webhook delivery back to pending for manual replay."""
    delivery = db.get(WebhookDelivery, delivery_id)
    if delivery is None:
        raise WebhookNotFoundError(f"Webhook delivery {delivery_id} not found")
    if delivery.status == "delivered":
        raise WebhookNotRetryableError(
            f"Webhook delivery {delivery_id} was already delivered"
        )
    delivery.status = "pending"
    delivery.max_attempts = max(delivery.max_attempts, delivery.attempts + 1)
    delivery.next_attempt_at = datetime.now(timezone.utc)
    db.commit()
    db.refresh(delivery)
    return delivery


def _run_webhooks_once() -> None:
    db = SessionLocal()
    try:
        deliver_due_webhooks(db)
    finally:
        db.close()


async def webhook_dispatcher_loop() -> None:
    """Periodically deliver pending outbound webhooks."""
    while True:
        await asyncio.sleep(settings.webhook_poll_interval_seconds)
        try:
            await run_in_threadpool(_run_webhooks_once)
        except Exception as exc:
            print(f"[webhook-dispatcher] Error delivering webhooks: {exc!r}")
