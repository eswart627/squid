from collections.abc import Callable
from uuid import uuid4

import httpx
from redis import Redis
from redis.exceptions import ResponseError

from squid.registry import TaskHandler, TaskNotRegisteredError, TaskRegistry


class Worker:
    """Customer-side worker process that claims and executes Squid jobs."""

    def __init__(
        self,
        squid_url: str,
        redis_url: str,
        stream_name: str = "jobs",
        group_name: str = "workers",
        worker_id: str | None = None,
    ) -> None:
        self.squid_url = squid_url.rstrip("/")
        self.stream_name = stream_name
        self.group_name = group_name
        self.worker_id = worker_id or f"worker-{uuid4().hex[:8]}"
        self.registry = TaskRegistry()
        self.redis = Redis.from_url(redis_url, decode_responses=True)

    def task(self, name: str) -> Callable[[TaskHandler], TaskHandler]:
        """Decorator that registers a local Python function under a task name."""

        def decorator(func: TaskHandler) -> TaskHandler:
            self.registry.register(name, func)
            return func

        return decorator

    def ensure_consumer_group(self) -> None:
        """Create the Redis consumer group if it does not already exist."""
        try:
            self.redis.xgroup_create(
                name=self.stream_name,
                groupname=self.group_name,
                id="0",
                mkstream=True,
            )
        except ResponseError as exc:
            if "BUSYGROUP" not in str(exc):
                raise

    def process_message(
        self,
        http: httpx.Client,
        entry_id: str,
        fields: dict[str, str],
    ) -> None:
        """Claim a single dispatched job from Squid and execute its local handler."""
        job_id = fields.get("job_id")
        if not job_id:
            print(f"[{self.worker_id}] Skipping malformed entry {entry_id}: {fields}")
            self.redis.xack(self.stream_name, self.group_name, entry_id)
            return

        response = http.post(
            f"{self.squid_url}/jobs/{job_id}/claim",
            json={"worker_id": self.worker_id},
        )
        if response.status_code in (404, 409):
            print(
                f"[{self.worker_id}] Skipping job {job_id} "
                f"({response.status_code}: {response.json().get('detail')})"
            )
            self.redis.xack(self.stream_name, self.group_name, entry_id)
            return

        response.raise_for_status()
        claimed = response.json()
        task_name = claimed["task"]
        payload = claimed["payload"]

        try:
            handler = self.registry.get(task_name)
        except TaskNotRegisteredError as exc:
            print(f"[{self.worker_id}] Job {job_id} failed: {exc}")
            return

        print(f"[{self.worker_id}] Executing job {job_id} ({task_name})")
        try:
            result = handler(payload)
        except Exception as exc:
            print(f"[{self.worker_id}] Job {job_id} raised an error: {exc!r}")
            return

        # Stage 5 will POST this result to /jobs/{job_id}/complete and call XACK
        # only after PostgreSQL confirms the durable write.
        print(f"[{self.worker_id}] Job {job_id} finished locally with result: {result}")

    def run(self, block_ms: int = 5000) -> None:
        """Start listening to the Redis Stream and executing claimed jobs."""
        self.ensure_consumer_group()
        print(
            f"[{self.worker_id}] Started. stream='{self.stream_name}' "
            f"group='{self.group_name}' tasks={self.registry.list_tasks()}"
        )
        with httpx.Client(timeout=10.0) as http:
            try:
                while True:
                    streams = self.redis.xreadgroup(
                        groupname=self.group_name,
                        consumername=self.worker_id,
                        streams={self.stream_name: ">"},
                        count=1,
                        block=block_ms,
                    )
                    for _stream, entries in streams:
                        for entry_id, fields in entries:
                            self.process_message(http, entry_id, fields)
            except KeyboardInterrupt:
                print(f"\n[{self.worker_id}] Shutting down.")
