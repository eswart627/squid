import json
from datetime import datetime
from typing import Any

from fastapi import HTTPException, status
from pydantic import BaseModel

from server.db.models import WebhookDelivery


def ensure_json_size_limit(value: Any, max_bytes: int, label: str) -> None:
    """Reject JSON values larger than max_bytes (UTF-8 encoded) with HTTP 413."""
    size = len(json.dumps(value, separators=(",", ":")).encode("utf-8"))
    if size > max_bytes:
        raise HTTPException(
            status_code=status.HTTP_413_CONTENT_TOO_LARGE,
            detail=(
                f"{label} size ({size} bytes) exceeds limit ({max_bytes} bytes). "
                "Store large files in your app's own object storage and pass a key instead."
            ),
        )


class WebhookDeliveryResponse(BaseModel):
    """Outbound webhook delivery status and attempt metadata."""

    id: str
    job_id: str
    event_type: str
    target_url: str
    status: str
    attempts: int
    max_attempts: int
    next_attempt_at: datetime
    last_status_code: int | None = None
    last_error: str | None = None
    delivered_at: datetime | None = None
    created_at: datetime


def to_webhook_response(delivery: WebhookDelivery) -> WebhookDeliveryResponse:
    """Convert a WebhookDelivery ORM row to its API response schema."""
    return WebhookDeliveryResponse(
        id=str(delivery.id),
        job_id=str(delivery.job_id),
        event_type=delivery.event_type,
        target_url=delivery.target_url,
        status=delivery.status,
        attempts=delivery.attempts,
        max_attempts=delivery.max_attempts,
        next_attempt_at=delivery.next_attempt_at,
        last_status_code=delivery.last_status_code,
        last_error=delivery.last_error,
        delivered_at=delivery.delivered_at,
        created_at=delivery.created_at,
    )
