import time
from unittest.mock import MagicMock, patch
from uuid import uuid4

import pytest

from squid import JobFailedError, NonRetryableError, SquidClient, TaskNotRegisteredError, Worker
from squid.registry import TaskRegistry


def test_task_registry_rules() -> None:
    reg = TaskRegistry()
    reg.register("orders.a", lambda payload: payload)
    assert reg.list_tasks() == ["orders.a"]
    assert callable(reg.get("orders.a"))

    with pytest.raises(ValueError):
        reg.register("orders.a", lambda payload: payload)
    with pytest.raises(ValueError):
        reg.register("   ", lambda payload: payload)
    with pytest.raises(TaskNotRegisteredError):
        reg.get("orders.missing")


def test_worker_skips_upload_on_none_and_supports_ctx() -> None:
    worker = Worker("http://squid.local")

    @worker.task("orders.email")
    def send_email(payload: dict) -> None:
        return None

    @worker.task("orders.with_ctx")
    def with_ctx(payload: dict, ctx) -> dict:
        return {"job_id": ctx.job_id, "order_id": payload["order_id"]}

    jid, ltok = str(uuid4()), str(uuid4())
    http = MagicMock()
    http.post.return_value = MagicMock(status_code=200, is_error=False, json=lambda: {"status": "succeeded"})

    worker._execute_claimed_job(
        http,
        {
            "job_id": jid,
            "task": "orders.email",
            "payload": {},
            "lease_token": ltok,
            "result_key": f"jobs/{jid}/{ltok}.json",
            "result_upload_url": "http://minio/put",
        },
    )
    http.put.assert_not_called()
    assert http.post.call_args.kwargs["json"]["result_key"] is None

    http.reset_mock()
    http.put.return_value = MagicMock(status_code=200)
    worker._execute_claimed_job(
        http,
        {
            "job_id": jid,
            "task": "orders.with_ctx",
            "payload": {"order_id": 7},
            "lease_token": ltok,
            "result_key": f"jobs/{jid}/{ltok}.json",
            "result_upload_url": "http://minio/put",
        },
    )
    http.put.assert_called_once()


def test_worker_retryable_flags() -> None:
    worker = Worker("http://squid.local")

    @worker.task("perm.fail")
    def perm(_payload: dict) -> None:
        raise NonRetryableError("bad data")

    @worker.task("temp.fail")
    def temp(_payload: dict) -> None:
        raise RuntimeError("blip")

    jid, ltok = str(uuid4()), str(uuid4())
    for task_name, expected in [("missing.task", False), ("perm.fail", False), ("temp.fail", True)]:
        http = MagicMock()
        http.post.return_value = MagicMock(status_code=200, is_error=False, json=lambda: {"status": "failed"})
        worker._execute_claimed_job(
            http,
            {
                "job_id": jid,
                "task": task_name,
                "payload": {},
                "lease_token": ltok,
                "result_key": "k",
                "result_upload_url": "http://minio/put",
            },
        )
        assert http.post.call_args.kwargs["json"]["retryable"] is expected


def test_worker_stops_and_skips_upload_on_lost_lease() -> None:
    worker = Worker("http://squid.local")

    @worker.task("slow.task")
    def slow(_payload: dict) -> dict:
        time.sleep(1.3)
        return {"ok": True}

    http = MagicMock()
    with patch("squid.worker.httpx.Client") as mock_cls:
        mock_cls.return_value.__enter__.return_value.post.return_value = MagicMock(status_code=409)
        worker._execute_claimed_job(
            http,
            {
                "job_id": str(uuid4()),
                "task": "slow.task",
                "payload": {},
                "lease_token": str(uuid4()),
                "lease_duration_seconds": 1,
                "result_key": "k",
                "result_upload_url": "http://minio/put",
            },
        )
    http.put.assert_not_called()
    http.post.assert_not_called()


def test_squid_client_submit_get_result_and_errors() -> None:
    client = SquidClient("http://squid.local")
    jid = str(uuid4())

    with patch("squid.client.httpx.Client") as mock_cls:
        post_resp = MagicMock()
        post_resp.json.return_value = {"job_id": jid, "status": "queued"}
        mock_cls.return_value.__enter__.return_value.post.return_value = post_resp
        out = client.submit("orders.a", {"x": 1}, payload_key="inputs/1/a", webhook_url="http://hook")
    assert out == jid

    with (
        patch.object(client, "get_job", return_value={"status": "succeeded", "result_download_url": "http://minio/get"}),
        patch("squid.client.httpx.Client") as mock_cls,
    ):
        dl = MagicMock()
        dl.json.return_value = {"invoice_id": "INV-1"}
        mock_cls.return_value.__enter__.return_value.get.return_value = dl
        assert client.wait_for_result(jid) == {"invoice_id": "INV-1"}

    with patch.object(client, "get_job", return_value={"status": "succeeded", "result_download_url": None}):
        assert client.get_result(jid) is None

    with patch.object(client, "get_job", return_value={"status": "failed", "error": "bad task"}):
        with pytest.raises(JobFailedError, match="bad task"):
            client.wait_for_result(jid)

    with patch.object(client, "get_job", return_value={"status": "queued"}):
        with pytest.raises(TimeoutError):
            client.wait_for_result(jid, poll_interval=0.01, timeout=0.02)
