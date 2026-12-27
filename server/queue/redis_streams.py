from redis import Redis
from redis.asyncio import Redis as AsyncRedis
from redis.exceptions import ResponseError

from server.core.config import settings

# Sync Redis client for short non-blocking operations (XADD, XACK).
# decode_responses=True returns normal Python strings instead of raw bytes.
redis_client = Redis.from_url(settings.redis_url, decode_responses=True)

# Async Redis client used by `async def /workers/poll` so idle waiting workers
# never block FastAPI's threadpool.
# redis-py 8 defaults socket_timeout to 5s, which collides with our 5s–30s
# XREADGROUP block wait; set it slightly above poll's max wait_seconds (30s).
async_redis_client = AsyncRedis.from_url(
    settings.redis_url,
    decode_responses=True,
    socket_timeout=35,
)


def enqueue_job(job_id: str) -> str:
    """Append a job_id entry to the Redis Stream and return its stream entry ID."""
    return redis_client.xadd(settings.redis_stream_name, {"job_id": job_id})


def ack_job(entry_id: str) -> int:
    """Acknowledge a processed Redis Stream entry after Postgres commits."""
    return redis_client.xack(
        settings.redis_stream_name,
        settings.redis_consumer_group,
        entry_id,
    )


async def ensure_consumer_group() -> None:
    """Create the Redis consumer group if it does not already exist."""
    try:
        await async_redis_client.xgroup_create(
            name=settings.redis_stream_name,
            groupname=settings.redis_consumer_group,
            id="0",
            mkstream=True,
        )
    except ResponseError as exc:
        if "BUSYGROUP" not in str(exc):
            raise


async def read_next_job(
    consumer_name: str,
    block_ms: int = 5000,
) -> tuple[str, dict[str, str]] | None:
    """Asynchronously wait for the next undelivered job entry from Redis Streams."""
    streams = await async_redis_client.xreadgroup(
        groupname=settings.redis_consumer_group,
        consumername=consumer_name,
        streams={settings.redis_stream_name: ">"},
        count=1,
        block=block_ms,
    )
    if not streams:
        return None
    _stream_name, entries = streams[0]
    if not entries:
        return None
    entry_id, fields = entries[0]
    return entry_id, fields
