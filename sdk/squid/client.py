import time
from typing import Any

import httpx


class JobFailedError(RuntimeError):
    """Raised when retrieving a result for a job that ended in 'failed'."""


class SquidClient:
    """Thin HTTP-only client for submitting Squid jobs and fetching results.

    Hides MinIO/S3 presigned URLs so callers work with normal Python values.
    """

    def __init__(self, squid_url: str, timeout: float = 10.0) -> None:
        self.squid_url = squid_url.rstrip("/")
        self.timeout = timeout

    def submit(
        self,
        task: str,
        payload: dict[str, Any] | None = None,
        payload_key: str | None = None,
        webhook_url: str | None = None,
    ) -> str:
        """Submit a background job and return its job_id."""
        body: dict[str, Any] = {"task": task, "payload": payload or {}}
        if payload_key is not None:
            body["payload_key"] = payload_key
        if webhook_url is not None:
            body["webhook_url"] = webhook_url

        with httpx.Client(timeout=self.timeout) as http:
            response = http.post(f"{self.squid_url}/jobs", json=body)
            response.raise_for_status()
            return response.json()["job_id"]

    def get_job(self, job_id: str) -> dict[str, Any]:
        """Fetch live job status and metadata from GET /jobs/{job_id}."""
        with httpx.Client(timeout=self.timeout) as http:
            response = http.get(f"{self.squid_url}/jobs/{job_id}")
            response.raise_for_status()
            return response.json()

    def get_result(self, job_id: str) -> Any:
        """Fetch and parse the result JSON for a succeeded job (None if no artifact)."""
        job = self.get_job(job_id)
        status = job["status"]
        if status == "failed":
            raise JobFailedError(job.get("error") or f"Job {job_id} failed")
        if status != "succeeded":
            raise RuntimeError(f"Job {job_id} is not finished (status: {status})")

        download_url = job.get("result_download_url")
        if not download_url:
            return None

        with httpx.Client(timeout=self.timeout) as http:
            response = http.get(download_url)
            response.raise_for_status()
            return response.json()

    def wait_for_result(
        self,
        job_id: str,
        poll_interval: float = 0.5,
        timeout: float = 30.0,
    ) -> Any:
        """Poll GET /jobs/{job_id} until the job finishes, then return its result."""
        deadline = time.monotonic() + timeout
        while True:
            job = self.get_job(job_id)
            if job["status"] == "succeeded":
                download_url = job.get("result_download_url")
                if not download_url:
                    return None
                with httpx.Client(timeout=self.timeout) as http:
                    response = http.get(download_url)
                    response.raise_for_status()
                    return response.json()
            if job["status"] == "failed":
                raise JobFailedError(job.get("error") or f"Job {job_id} failed")
            if time.monotonic() >= deadline:
                raise TimeoutError(
                    f"Timed out waiting for job {job_id} (last status: {job['status']})"
                )
            time.sleep(poll_interval)
