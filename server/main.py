from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.concurrency import run_in_threadpool

from server.api.artifacts import router as artifacts_router
from server.api.jobs import router as jobs_router
from server.storage.s3 import ensure_buckets


@asynccontextmanager
async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
    """Run one-time startup setup before accepting requests."""
    await run_in_threadpool(ensure_buckets)
    yield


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
