from datetime import datetime, timezone
from typing import Any
from uuid import uuid4

# Temporary in-memory storage for Stage 1.
# In Stage 2, this dictionary will be replaced with PostgreSQL.
_jobs: dict[str, dict[str, Any]] = {}


def create_job(task_name: str, payload: dict[str, Any]) -> dict[str, Any]:
    """Create a new queued job record and store it in memory."""
    job_id = str(uuid4())
    job = {
        "id": job_id,
        "task_name": task_name,
        "payload": payload,
        "status": "queued",
        "created_at": datetime.now(timezone.utc).isoformat(),
    }
    _jobs[job_id] = job
    return job
