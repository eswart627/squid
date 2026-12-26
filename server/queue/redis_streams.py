from redis import Redis

from server.core.config import settings

# Reusable Redis client. decode_responses=True returns normal Python strings
# instead of raw bytes (e.g. "job_id" instead of b"job_id").
redis_client = Redis.from_url(settings.redis_url, decode_responses=True)


def enqueue_job(job_id: str) -> str:
    """Append a job_id entry to the Redis Stream and return its stream entry ID."""
    return redis_client.xadd(settings.redis_stream_name, {"job_id": job_id})
