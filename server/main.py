import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager, suppress

from fastapi import FastAPI
from fastapi.concurrency import run_in_threadpool

from server.api.artifacts import router as artifacts_router
from server.api.jobs import router as jobs_router
from server.api.webhooks import router as webhooks_router
from server.api.workers import router as workers_router
from server.queue.redis_streams import async_redis_client, redis_client
from server.services.outbox_service import outbox_dispatcher_loop
from server.services.recovery_service import recovery_scheduler_loop
from server.services.retry_service import retry_scheduler_loop
from server.services.webhook_service import webhook_dispatcher_loop
from server.storage.s3 import ensure_buckets


@asynccontextmanager
async def lifespan(_app: FastAPI) -> AsyncGenerator[None]:
    """Run one-time startup setup, manage background loops, and close clients cleanly."""
    await run_in_threadpool(ensure_buckets)
    bg_tasks = [
        asyncio.create_task(outbox_dispatcher_loop()),
        asyncio.create_task(retry_scheduler_loop()),
        asyncio.create_task(recovery_scheduler_loop()),
        asyncio.create_task(webhook_dispatcher_loop()),
    ]
    try:
        yield
    finally:
        for task in bg_tasks:
            task.cancel()
        for task in bg_tasks:
            with suppress(asyncio.CancelledError):
                await task
        await async_redis_client.aclose()
        redis_client.close()


app = FastAPI(
    title="Squid",
    description="Self-hostable distributed background job execution platform",
    lifespan=lifespan,
)

app.include_router(artifacts_router)
app.include_router(jobs_router)
app.include_router(workers_router)
app.include_router(webhooks_router)


@app.get("/health")
def health_check() -> dict[str, str]:
    """Quick check to verify the Squid server is running."""
    return {"status": "ok"}
