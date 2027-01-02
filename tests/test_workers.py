from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
from uuid import uuid4

from fastapi.testclient import TestClient

from server.services.job_service import (
    JobLeaseError,
    JobNotClaimableError,
    JobNotFoundError,
)


def _fake_claimed_job(job_id, lease_token):
    now = datetime.now(timezone.utc)
    return SimpleNamespace(
        id=job_id,
        task_name="orders.generate_invoice",
        payload={"order_id": 1},
        lease_token=lease_token,
        lease_expires_at=now + timedelta(seconds=30),
    )


def test_claim_job_responses(client: TestClient) -> None:
    jid, ltok = uuid4(), uuid4()
    claimed = _fake_claimed_job(jid, ltok)
    with patch("server.api.workers.claim_job", return_value=claimed):
        resp = client.post(f"/jobs/{jid}/claim", json={"worker_id": "w1"})
    assert resp.status_code == 200
    body = resp.json()
    assert body["lease_token"] == str(ltok)
    assert body["payload"] == {"order_id": 1}
    assert "result_upload_url" not in body

    with patch("server.api.workers.claim_job", side_effect=JobNotFoundError("missing")):
        assert client.post(f"/jobs/{uuid4()}/claim", json={"worker_id": "w1"}).status_code == 404
    with patch("server.api.workers.claim_job", side_effect=JobNotClaimableError("running")):
        assert client.post(f"/jobs/{jid}/claim", json={"worker_id": "w1"}).status_code == 409


def test_poll_next_job_empty_and_claimed(client: TestClient) -> None:
    with (
        patch("server.api.workers.ensure_consumer_group", AsyncMock()),
        patch("server.api.workers.read_next_job", AsyncMock(return_value=None)),
    ):
        resp = client.post("/workers/poll", json={"worker_id": "w1", "wait_seconds": 1})
    assert resp.status_code == 204

    jid, ltok = uuid4(), uuid4()
    claimed = _fake_claimed_job(jid, ltok)
    with (
        patch("server.api.workers.ensure_consumer_group", AsyncMock()),
        patch(
            "server.api.workers.read_next_job",
            AsyncMock(side_effect=[("1-0", {"bad": "data"}), ("2-0", {"job_id": str(jid)})]),
        ),
        patch("server.api.workers.ack_job") as mock_ack,
        patch("server.api.workers._claim_from_poll") as mock_claim,
    ):
        mock_claim.return_value = {
            "job_id": str(jid),
            "task": "orders.generate_invoice",
            "payload": {"order_id": 1},
            "lease_token": str(ltok),
            "lease_expires_at": claimed.lease_expires_at.isoformat(),
            "lease_duration_seconds": 30,
        }
        resp = client.post("/workers/poll", json={"worker_id": "w1", "wait_seconds": 2})
    assert resp.status_code == 200
    assert resp.json()["job_id"] == str(jid)
    mock_ack.assert_called_once_with("1-0")


def test_heartbeat_endpoint(client: TestClient) -> None:
    jid, ltok = uuid4(), uuid4()
    new_exp = datetime.now(timezone.utc) + timedelta(seconds=30)
    with patch(
        "server.api.workers.heartbeat_job",
        return_value=SimpleNamespace(id=jid, lease_expires_at=new_exp),
    ):
        resp = client.post(f"/jobs/{jid}/heartbeat", json={"lease_token": str(ltok)})
    assert resp.status_code == 200
    assert resp.json()["job_id"] == str(jid)

    with patch("server.api.workers.heartbeat_job", side_effect=JobLeaseError("stale")):
        assert client.post(f"/jobs/{jid}/heartbeat", json={"lease_token": str(ltok)}).status_code == 409
    with patch("server.api.workers.heartbeat_job", side_effect=JobNotFoundError("missing")):
        assert client.post(f"/jobs/{uuid4()}/heartbeat", json={"lease_token": str(ltok)}).status_code == 404


def test_complete_job_enforces_size_limit_and_acks_after_commit(
    client: TestClient,
) -> None:
    jid, ltok = uuid4(), uuid4()

    # Oversized result -> 413 without committing or XACKing
    with (
        patch("server.api.workers.complete_job") as mock_complete,
        patch("server.api.workers.ack_job") as mock_ack,
    ):
        resp = client.post(
            f"/jobs/{jid}/complete",
            json={"lease_token": str(ltok), "result": {"data": "x" * 300_000}},
        )
    assert resp.status_code == 413
    mock_complete.assert_not_called()
    mock_ack.assert_not_called()

    # Happy path with JSON result -> commit before XACK
    order: list[str] = []

    def fake_complete(**_kwargs):
        order.append("commit")
        return SimpleNamespace(id=jid, status="succeeded", stream_entry_id="10-0")

    with (
        patch("server.api.workers.complete_job", side_effect=fake_complete) as mock_complete,
        patch("server.api.workers.ack_job", side_effect=lambda eid: order.append(f"ack:{eid}")),
    ):
        resp = client.post(
            f"/jobs/{jid}/complete",
            json={"lease_token": str(ltok), "result": {"invoice_id": "INV-1"}},
        )
    assert resp.status_code == 200
    assert mock_complete.call_args.kwargs["result"] == {"invoice_id": "INV-1"}
    assert order == ["commit", "ack:10-0"]

    # Optional result=None succeeds cleanly
    with (
        patch(
            "server.api.workers.complete_job",
            return_value=SimpleNamespace(id=jid, status="succeeded", stream_entry_id="11-0"),
        ) as mock_complete,
        patch("server.api.workers.ack_job") as mock_ack,
    ):
        resp = client.post(
            f"/jobs/{jid}/complete",
            json={"lease_token": str(ltok), "result": None},
        )
    assert resp.status_code == 200
    assert mock_complete.call_args.kwargs["result"] is None
    mock_ack.assert_called_once_with("11-0")


def test_fail_job_endpoint(client: TestClient) -> None:
    jid, ltok = uuid4(), uuid4()
    with (
        patch(
            "server.api.workers.fail_job",
            return_value=SimpleNamespace(id=jid, status="retry_wait", stream_entry_id="12-0"),
        ) as mock_fail,
        patch("server.api.workers.ack_job") as mock_ack,
    ):
        resp = client.post(
            f"/jobs/{jid}/fail",
            json={"lease_token": str(ltok), "error": "timeout", "retryable": True},
        )
    assert resp.status_code == 200
    assert resp.json()["status"] == "retry_wait"
    assert mock_fail.call_args.kwargs["retryable"] is True
    mock_ack.assert_called_once_with("12-0")

    with (
        patch("server.api.workers.fail_job", side_effect=JobLeaseError("stale")),
        patch("server.api.workers.ack_job") as mock_ack,
    ):
        resp = client.post(
            f"/jobs/{jid}/fail",
            json={"lease_token": str(ltok), "error": "timeout"},
        )
    assert resp.status_code == 409
    mock_ack.assert_not_called()
