import hashlib
import hmac
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock, patch
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient

from server.db.models import WebhookDelivery
from server.services.webhook_service import (
    WebhookNotFoundError,
    WebhookNotRetryableError,
    deliver_due_webhooks,
    enqueue_webhook_delivery,
    retry_webhook_delivery,
    sign_webhook_payload,
)


def test_sign_webhook_payload_matches_hmac_sha256() -> None:
    raw = b'{"event":"job.succeeded"}'
    ts = "1700000000"
    sig = sign_webhook_payload("secret", ts, raw)
    expected = "sha256=" + hmac.new(b"secret", f"{ts}.".encode() + raw, hashlib.sha256).hexdigest()
    assert hmac.compare_digest(sig, expected)


def test_enqueue_webhook_delivery_is_transactional_and_optional() -> None:
    db = MagicMock()
    job_no_wh = SimpleNamespace(id=uuid4(), webhook_url=None)
    assert enqueue_webhook_delivery(db, job_no_wh, "job.succeeded") is None
    db.add.assert_not_called()

    job_with_wh = SimpleNamespace(
        id=uuid4(),
        task_name="orders.generate_invoice",
        status="succeeded",
        webhook_url="http://example.com/hook",
        result_key="jobs/1/a.json",
        result_size_bytes=40,
        error=None,
        completed_at=datetime.now(timezone.utc),
    )
    delivery = enqueue_webhook_delivery(db, job_with_wh, "job.succeeded")
    assert isinstance(delivery, WebhookDelivery)
    assert delivery.status == "pending"
    db.add.assert_called_once_with(delivery)
    db.commit.assert_not_called()


def test_deliver_due_webhooks_handles_200_500_and_exhaustion() -> None:
    now = datetime.now(timezone.utc)
    d_ok = SimpleNamespace(id=uuid4(), job_id=uuid4(), event_type="job.succeeded", target_url="http://ok/h", payload={"result_key": "jobs/1/a.json"}, status="pending", attempts=0, max_attempts=5, next_attempt_at=now, last_status_code=None, last_error=None, delivered_at=None)
    d_retry = SimpleNamespace(id=uuid4(), job_id=uuid4(), event_type="job.succeeded", target_url="http://err/h", payload={"result_key": None}, status="pending", attempts=0, max_attempts=5, next_attempt_at=now, last_status_code=None, last_error=None, delivered_at=None)
    d_fail = SimpleNamespace(id=uuid4(), job_id=uuid4(), event_type="job.failed", target_url="http://err/h", payload={"result_key": None}, status="pending", attempts=4, max_attempts=5, next_attempt_at=now, last_status_code=None, last_error=None, delivered_at=None)
    db = MagicMock()
    db.execute.return_value.scalars.return_value.all.return_value = [d_ok, d_retry, d_fail]

    def fake_post(url: str, content: bytes, headers: dict[str, str]) -> MagicMock:
        assert headers["X-Squid-Signature"].startswith("sha256=")
        assert headers["X-Squid-Event-Id"]
        return MagicMock(status_code=200 if "ok" in url else 500)

    with (
        patch("server.services.webhook_service.create_presigned_download_url", return_value="http://minio/signed"),
        patch("server.services.webhook_service.httpx.Client") as mock_cls,
    ):
        mock_cls.return_value.__enter__.return_value.post.side_effect = fake_post
        delivered = deliver_due_webhooks(db)

    assert delivered == [str(d_ok.id)]
    assert d_ok.status == "delivered" and d_ok.last_status_code == 200
    assert d_retry.status == "pending" and d_retry.attempts == 1
    assert d_fail.status == "failed" and d_fail.attempts == 5


def test_retry_webhook_delivery_service_and_endpoint(client: TestClient) -> None:
    now = datetime.now(timezone.utc)
    failed = SimpleNamespace(
        id=uuid4(),
        job_id=uuid4(),
        event_type="job.succeeded",
        target_url="http://example.com/hook",
        status="failed",
        attempts=5,
        max_attempts=5,
        next_attempt_at=now,
        last_status_code=None,
        last_error="down",
        delivered_at=None,
        created_at=now,
    )
    db = MagicMock()
    db.get.return_value = failed
    retry_webhook_delivery(db, failed.id)
    assert failed.status == "pending"
    assert failed.max_attempts == 6

    delivered = SimpleNamespace(**{**failed.__dict__, "status": "delivered"})
    db.get.return_value = delivered
    with pytest.raises(WebhookNotRetryableError):
        retry_webhook_delivery(db, delivered.id)

    with patch("server.api.webhooks.retry_webhook_delivery", return_value=failed):
        resp = client.post(f"/webhooks/{failed.id}/retry")
    assert resp.status_code == 200
    assert resp.json()["status"] == "pending"

    with patch("server.api.webhooks.retry_webhook_delivery", side_effect=WebhookNotFoundError("missing")):
        assert client.post(f"/webhooks/{uuid4()}/retry").status_code == 404
    with patch("server.api.webhooks.retry_webhook_delivery", side_effect=WebhookNotRetryableError("done")):
        assert client.post(f"/webhooks/{failed.id}/retry").status_code == 409
