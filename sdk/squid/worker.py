import inspect
import json
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any
from uuid import uuid4

import httpx

from squid.registry import TaskHandler, TaskNotRegisteredError, TaskRegistry


class NonRetryableError(Exception):
    """Raise from a task handler when retrying cannot fix the failure."""


@dataclass(frozen=True)
class JobContext:
    """Execution metadata passed to handlers that accept a second parameter."""

    job_id: str
    task: str
    payload_download_url: str | None = None


class Worker:
    """Customer-side worker process that pulls and executes Squid jobs over HTTP.

    Workers need ONLY `squid_url` — no Redis credentials, no S3 keys, no boto3.
    """

    def __init__(
        self,
        squid_url: str,
        worker_id: str | None = None,
        poll_wait_seconds: int = 5,
    ) -> None:
        self.squid_url = squid_url.rstrip("/")
        self.worker_id = worker_id or f"worker-{uuid4().hex[:8]}"
        self.poll_wait_seconds = poll_wait_seconds
        self.registry = TaskRegistry()

    def task(self, name: str) -> Callable[[TaskHandler], TaskHandler]:
        """Decorator that registers a local Python function under a task name."""

        def decorator(func: TaskHandler) -> TaskHandler:
            self.registry.register(name, func)
            return func

        return decorator

    def _invoke_handler(
        self,
        handler: TaskHandler,
        payload: dict[str, Any],
        ctx: JobContext,
    ) -> Any:
        param_count = len(inspect.signature(handler).parameters)
        if param_count >= 2:
            return handler(payload, ctx)
        return handler(payload)

    def _report(
        self,
        http: httpx.Client,
        job_id: str,
        endpoint: str,
        body: dict[str, Any],
    ) -> None:
        try:
            response = http.post(
                f"{self.squid_url}/jobs/{job_id}/{endpoint}",
                json=body,
            )
        except httpx.RequestError as exc:
            print(
                f"[{self.worker_id}] Network error reporting {endpoint} for "
                f"job {job_id}: {exc!r}"
            )
            return

        if response.status_code in (404, 409):
            print(
                f"[{self.worker_id}] Could not report {endpoint} for job {job_id} "
                f"({response.status_code}: {response.json().get('detail')})"
            )
            return

        if response.is_error:
            print(
                f"[{self.worker_id}] Server error reporting {endpoint} for "
                f"job {job_id} ({response.status_code}: {response.text})"
            )
            return

        print(
            f"[{self.worker_id}] Job {job_id} reported '{endpoint}' "
            f"(status={response.json()['status']})"
        )

    def _start_heartbeat(
        self,
        job_id: str,
        lease_token: str,
        lease_duration_seconds: int,
    ) -> tuple[threading.Event, threading.Event, threading.Thread]:
        """Run a daemon thread that extends the lease while the task executes."""
        stop_event = threading.Event()
        lease_lost_event = threading.Event()
        interval = max(1.0, lease_duration_seconds / 3.0)

        def _beat() -> None:
            with httpx.Client(timeout=5.0) as hb_http:
                while not stop_event.wait(interval):
                    try:
                        resp = hb_http.post(
                            f"{self.squid_url}/jobs/{job_id}/heartbeat",
                            json={"lease_token": lease_token},
                        )
                    except httpx.RequestError as exc:
                        print(
                            f"[{self.worker_id}] Heartbeat error for job {job_id}: {exc!r}"
                        )
                        continue
                    if resp.status_code in (404, 409):
                        print(
                            f"[{self.worker_id}] Lost lease for job {job_id} "
                            f"({resp.status_code}). Stopping heartbeats."
                        )
                        lease_lost_event.set()
                        return

        thread = threading.Thread(
            target=_beat,
            name=f"heartbeat-{job_id[:8]}",
            daemon=True,
        )
        thread.start()
        return stop_event, lease_lost_event, thread

    def _execute_claimed_job(
        self,
        http: httpx.Client,
        claimed: dict[str, Any],
    ) -> None:
        job_id = claimed["job_id"]
        task_name = claimed["task"]
        payload = claimed["payload"]
        lease_token = claimed["lease_token"]
        lease_duration = int(claimed.get("lease_duration_seconds", 30))
        result_key = claimed["result_key"]
        result_upload_url = claimed["result_upload_url"]
        ctx = JobContext(
            job_id=job_id,
            task=task_name,
            payload_download_url=claimed.get("payload_download_url"),
        )

        try:
            handler = self.registry.get(task_name)
        except TaskNotRegisteredError as exc:
            print(f"[{self.worker_id}] Job {job_id} failed permanently: {exc}")
            self._report(
                http,
                job_id,
                "fail",
                {"lease_token": lease_token, "error": str(exc), "retryable": False},
            )
            return

        print(f"[{self.worker_id}] Executing job {job_id} ({task_name})")
        stop_event, lease_lost_event, hb_thread = self._start_heartbeat(
            job_id,
            lease_token,
            lease_duration,
        )
        try:
            result = self._invoke_handler(handler, payload, ctx)
        except NonRetryableError as exc:
            error_text = f"{type(exc).__name__}: {exc}"
            print(f"[{self.worker_id}] Job {job_id} failed permanently: {error_text}")
            self._report(
                http,
                job_id,
                "fail",
                {"lease_token": lease_token, "error": error_text, "retryable": False},
            )
            return
        except Exception as exc:
            error_text = f"{type(exc).__name__}: {exc}"
            print(f"[{self.worker_id}] Job {job_id} raised an error: {error_text}")
            self._report(
                http,
                job_id,
                "fail",
                {"lease_token": lease_token, "error": error_text, "retryable": True},
            )
            return
        finally:
            stop_event.set()
            hb_thread.join(timeout=2.0)

        if lease_lost_event.is_set():
            print(
                f"[{self.worker_id}] Job {job_id} finished after lease was lost; "
                "skipping result upload."
            )
            return

        # Skip uploading when the handler returns None (fire-and-forget tasks).
        if result is None:
            self._report(
                http,
                job_id,
                "complete",
                {"lease_token": lease_token, "result_key": None},
            )
            return

        # Upload result JSON directly to MinIO/S3 via the presigned PUT URL.
        try:
            encoded = json.dumps(result).encode("utf-8")
            upload_resp = http.put(
                result_upload_url,
                content=encoded,
                headers={"Content-Type": "application/json"},
            )
            upload_resp.raise_for_status()
        except Exception as exc:
            error_text = f"Result upload failed: {type(exc).__name__}: {exc}"
            print(f"[{self.worker_id}] Job {job_id} failed: {error_text}")
            self._report(
                http,
                job_id,
                "fail",
                {"lease_token": lease_token, "error": error_text, "retryable": True},
            )
            return

        # Tell Squid only the result_key; Squid verifies HEAD in MinIO, commits PG, then XACKs.
        self._report(
            http,
            job_id,
            "complete",
            {"lease_token": lease_token, "result_key": result_key},
        )

    def run(self) -> None:
        """Long-poll Squid over HTTP and execute claimed jobs."""
        print(
            f"[{self.worker_id}] Started. squid_url='{self.squid_url}' "
            f"tasks={self.registry.list_tasks()}"
        )
        # Read timeout exceeds poll_wait_seconds so normal long-polls don't time out.
        timeout = httpx.Timeout(timeout=self.poll_wait_seconds + 15.0)
        with httpx.Client(timeout=timeout) as http:
            try:
                while True:
                    try:
                        response = http.post(
                            f"{self.squid_url}/workers/poll",
                            json={
                                "worker_id": self.worker_id,
                                "wait_seconds": self.poll_wait_seconds,
                            },
                        )
                    except httpx.RequestError as exc:
                        print(f"[{self.worker_id}] Poll error: {exc!r}. Retrying in 2s...")
                        time.sleep(2)
                        continue

                    if response.status_code == 204:
                        continue

                    if response.is_error:
                        print(
                            f"[{self.worker_id}] Poll failed ({response.status_code}). "
                            "Retrying in 2s..."
                        )
                        time.sleep(2)
                        continue

                    self._execute_claimed_job(http, response.json())
            except KeyboardInterrupt:
                print(f"\n[{self.worker_id}] Shutting down.")
