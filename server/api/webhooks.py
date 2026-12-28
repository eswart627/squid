from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, status
from sqlalchemy.orm import Session

from server.api.schemas import WebhookDeliveryResponse, to_webhook_response
from server.db.session import get_db
from server.services.webhook_service import (
    WebhookNotFoundError,
    WebhookNotRetryableError,
    retry_webhook_delivery,
)

router = APIRouter()


@router.post(
    "/webhooks/{delivery_id}/retry",
    response_model=WebhookDeliveryResponse,
)
def retry_webhook_endpoint(
    delivery_id: UUID,
    db: Session = Depends(get_db),
) -> WebhookDeliveryResponse:
    """Manually reset a failed webhook delivery back to pending for replay."""
    try:
        delivery = retry_webhook_delivery(db=db, delivery_id=delivery_id)
    except WebhookNotFoundError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=str(exc),
        ) from exc
    except WebhookNotRetryableError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=str(exc),
        ) from exc

    return to_webhook_response(delivery)
