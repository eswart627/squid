from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import patch
from uuid import uuid4

from fastapi.testclient import TestClient

from server.services.job_service import JobNotFoundError


def test_health_check(client: TestClient) -> None:
    resp = client.get("/health")
    assert resp.status_code == 200
    assert resp.json() == {"status": "ok"}


def test_submit_job_returns_202_without_direct_redis_dispatch(
    client: TestClient,
) -> None:
    job_id = uuid4()
    fake_job = SimpleNamespace(id=job_id, status="queued")
    with (
        patch("server.api.jobs.create_job", return_value=fake_job) as mock_create,
        patch(
            "server.services.dispatch_service.dispatch_job",
            side_effect=AssertionError("POST /jobs must not dispatch directly to Redis"),
        ),
    ):
        resp = client.post(
            "/jobs",
            json={
                "task": "orders.generate_invoice",
                "payload": {"order_id": 501},
                "max_attempts": 5,
                "webhook_url": "https://example.com/webhooks/squid",
            },
        )
    assert resp.status_code == 202
    assert resp.json() == {"job_id": str(job_id), "status": "queued"}
    assert mock_create.call_args.kwargs["max_attempts"] == 5
    assert mock_create.call_args.kwargs["webhook_url"] == "https://example.com/webhooks/squid"


def test_submit_job_validation_errors(client: TestClient) -> None:
    bad_bodies = [
        {"payload": {}},
        {"task": "   ", "payload": {}},
        {"task": "orders.a", "max_attempts": 0},
        {"task": "orders.a", "max_attempts": 21},
        {"task": "orders.a", "webhook_url": "ftp://invalid.local/hook"},
    ]
    for body in bad_bodies:
        resp = client.post("/jobs", json=body)
        assert resp.status_code == 422, f"Expected 422 for {body}, got {resp.status_code}"


def test_get_job_invalid_uuid_and_not_found(client: TestClient) -> None:
    assert client.get("/jobs/not-a-uuid").status_code == 422
    with patch("server.api.jobs.get_job", side_effect=JobNotFoundError("missing")):
        assert client.get(f"/jobs/{uuid4()}").status_code == 404


def test_get_job_statuses(client: TestClient) -> None:
    job_id = uuid4()
    now = datetime.now(timezone.utc)

    queued = SimpleNamespace(
        id=job_id,
        task_name="orders.generate_invoice",
        status="queued",
        attempts=0,
        max_attempts=3,
        next_retry_at=None,
        result_key=None,
        result_size_bytes=None,
        error=None,
        created_at=now,
        completed_at=None,
    )
    with patch("server.api.jobs.get_job", return_value=queued):
        body = client.get(f"/jobs/{job_id}").json()
    assert body["status"] == "queued"
    assert body["result_download_url"] is None

    succeeded = SimpleNamespace(
        **{
            **queued.__dict__,
            "status": "succeeded",
            "attempts": 1,
            "result_key": f"jobs/{job_id}/lease.json",
            "result_size_bytes": 46,
            "completed_at": now,
        }
    )
    with (
        patch("server.api.jobs.get_job", return_value=succeeded),
        patch(
            "server.api.jobs.create_presigned_download_url",
            return_value="http://minio.local/signed-get",
        ) as mock_sign,
    ):
        body = client.get(f"/jobs/{job_id}").json()
    assert body["status"] == "succeeded"
    assert body["result_size_bytes"] == 46
    assert body["result_download_url"] == "http://minio.local/signed-get"
    mock_sign.assert_called_once()

    failed = SimpleNamespace(
        **{
            **queued.__dict__,
            "status": "failed",
            "attempts": 3,
            "error": "boom",
            "completed_at": now,
        }
    )
    with patch("server.api.jobs.get_job", return_value=failed):
        body = client.get(f"/jobs/{job_id}").json()
    assert body["status"] == "failed"
    assert body["error"] == "boom"
    assert body["result_download_url"] is None


def test_list_job_attempts(client: TestClient) -> None:
    job_id = uuid4()
    now = datetime.now(timezone.utc)
    fake_attempts = [
        SimpleNamespace(
            attempt_number=1,
            worker_id="w1",
            status="failed",
            error="temp",
            started_at=now,
            finished_at=now,
        ),
        SimpleNamespace(
            attempt_number=2,
            worker_id="w2",
            status="succeeded",
            error=None,
            started_at=now,
            finished_at=now,
        ),
    ]
    with patch("server.api.jobs.list_job_attempts", return_value=fake_attempts):
        resp = client.get(f"/jobs/{job_id}/attempts")
    assert resp.status_code == 200
    assert [a["status"] for a in resp.json()] == ["failed", "succeeded"]

    with patch("server.api.jobs.list_job_attempts", side_effect=JobNotFoundError("missing")):
        assert client.get(f"/jobs/{uuid4()}/attempts").status_code == 404


def test_list_job_webhooks(client: TestClient) -> None:
    job_id = uuid4()
    now = datetime.now(timezone.utc)
    fake_delivery = SimpleNamespace(
        id=uuid4(),
        job_id=job_id,
        event_type="job.succeeded",
        target_url="http://example.com/hook",
        status="delivered",
        attempts=1,
        max_attempts=5,
        next_attempt_at=now,
        last_status_code=200,
        last_error=None,
        delivered_at=now,
        created_at=now,
    )
    with patch("server.api.jobs.list_job_webhooks", return_value=[fake_delivery]):
        resp = client.get(f"/jobs/{job_id}/webhooks")
    assert resp.status_code == 200
    assert resp.json()[0]["status"] == "delivered"


def test_artifact_upload_url(client: TestClient) -> None:
    with patch(
        "server.api.artifacts.create_presigned_upload_url",
        return_value="http://minio.local/signed-put",
    ):
        resp = client.post(
            "/artifacts/upload-url",
            json={"filename": "../evil/report.pdf", "content_type": "application/pdf"},
        )
    assert resp.status_code == 200
    body = resp.json()
    assert body["payload_key"].startswith("inputs/")
    assert body["payload_key"].endswith("/report.pdf")
    assert ".." not in body["payload_key"]
    assert body["upload_url"] == "http://minio.local/signed-put"
