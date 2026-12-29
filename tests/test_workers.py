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


def _fake_claimed_job(job_id, lease_token, payload_key=None):
    now = datetime.now(timezone.utc)
    return SimpleNamespace(
        id=job_id,
        task_name="orders.generate_invoice",
        payload={"order_id": 1},
        payload_key=payload_key,
        lease_token=lease_token,
        lease_expires_at=now + timedelta(seconds=30),
    )


def test_claim_job_responses(client: TestClient) -> None:
    jid, ltok = uuid4(), uuid4()
    claimed = _fake_claimed_job(jid, ltok, payload_key="inputs/a/file.pdf")
    with (
        patch("server.api.workers.claim_job", return_value=claimed),
        patch("server.api.workers.create_presigned_download_url", return_value="http://minio/get"),
        patch("server.api.workers.create_presigned_upload_url", return_value="http://minio/put"),
    ):
        resp = client.post(f"/jobs/{jid}/claim", json={"worker_id": "w1"})
    assert resp.status_code == 200
    body = resp.json()
    assert body["lease_token"] == str(ltok)
    assert body["payload_download_url"] == "http://minio/get"
    assert body["result_upload_url"] == "http://minio/put"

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
            "payload_download_url": None,
            "lease_token": str(ltok),
            "lease_expires_at": claimed.lease_expires_at.isoformat(),
            "lease_duration_seconds": 30,
            "result_key": f"jobs/{jid}/{ltok}.json",
            "result_upload_url": "http://minio/put",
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


def test_complete_job_validates_key_object_and_acks_after_commit(
    client: TestClient,
) -> None:
    jid, ltok = uuid4(), uuid4()
    good_key = f"jobs/{jid}/{ltok}.json"

    # Mismatched result_key -> 400
    resp = client.post(
        f"/jobs/{jid}/complete",
        json={"lease_token": str(ltok), "result_key": "jobs/wrong/key.json"},
    )
    assert resp.status_code == 400

    # Object missing in MinIO -> 400
    with patch("server.api.workers.get_object_size", return_value=None):
        resp = client.post(
            f"/jobs/{jid}/complete",
            json={"lease_token": str(ltok), "result_key": good_key},
        )
    assert resp.status_code == 400

    # Happy path -> commit before XACK
    order: list[str] = []

    def fake_complete(**_kwargs):
        order.append("commit")
        return SimpleNamespace(id=jid, status="succeeded", stream_entry_id="10-0")

    with (
        patch("server.api.workers.get_object_size", return_value=42),
        patch("server.api.workers.complete_job", side_effect=fake_complete),
        patch("server.api.workers.ack_job", side_effect=lambda eid: order.append(f"ack:{eid}")),
    ):
        resp = client.post(
            f"/jobs/{jid}/complete",
            json={"lease_token": str(ltok), "result_key": good_key},
        )
    assert resp.status_code == 200
    assert order == ["commit", "ack:10-0"]

    # Optional result_key=None skips MinIO HEAD
    with (
        patch("server.api.workers.get_object_size") as mock_head,
        patch(
            "server.api.workers.complete_job",
            return_value=SimpleNamespace(id=jid, status="succeeded", stream_entry_id="11-0"),
        ),
        patch("server.api.workers.ack_job") as mock_ack,
    ):
        resp = client.post(
            f"/jobs/{jid}/complete",
            json={"lease_token": str(ltok), "result_key": None},
        )
    assert resp.status_code == 200
    mock_head.assert_not_called()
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
