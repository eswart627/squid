from datetime import datetime

from pydantic import BaseModel

from server.db.models import WebhookDelivery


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
