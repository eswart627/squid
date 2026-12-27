import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, suppress

from fastapi import FastAPI
from fastapi.concurrency import run_in_threadpool

from server.api.artifacts import router as artifacts_router
from server.api.jobs import router as jobs_router
from server.services.recovery_service import recovery_scheduler_loop
from server.services.retry_service import retry_scheduler_loop
from server.storage.s3 import ensure_buckets


@asynccontextmanager
async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
    """Run one-time startup setup and manage background scheduler tasks."""
    await run_in_threadpool(ensure_buckets)
    retry_task = asyncio.create_task(retry_scheduler_loop())
    recovery_task = asyncio.create_task(recovery_scheduler_loop())
    try:
        yield
    finally:
        for task in (retry_task, recovery_task):
            task.cancel()
        for task in (retry_task, recovery_task):
            with suppress(asyncio.CancelledError):
                await task


app = FastAPI(
    title="Squid",
    description="Self-hostable distributed background job execution platform",
    lifespan=lifespan,
)

app.include_router(artifacts_router)
app.include_router(jobs_router)


@app.get("/health")
def health_check() -> dict[str, str]:
    """Quick check to verify the Squid server is running."""
    return {"status": "ok"}
