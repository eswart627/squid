from fastapi import FastAPI

from server.api.jobs import router as jobs_router

app = FastAPI(
    title="Squid",
    description="Self-hostable distributed background job execution platform",
)

app.include_router(jobs_router)


@app.get("/health")
def health_check() -> dict[str, str]:
    """Quick check to verify the Relay server is running."""
    return {"status": "ok"}
