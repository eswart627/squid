import os
from collections.abc import Iterator
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from fastapi.testclient import TestClient

# Safe fallback settings so tests can run cleanly on CI without a local .env file.
os.environ.setdefault("DATABASE_URL", "postgresql+psycopg://test:test@localhost:5432/test")
os.environ.setdefault("REDIS_URL", "redis://localhost:6379/0")
os.environ.setdefault("S3_ACCESS_KEY", "test-access-key")
os.environ.setdefault("S3_SECRET_KEY", "test-secret-key")
os.environ.setdefault("WEBHOOK_SIGNING_SECRET", "test-webhook-secret")

from server.db.session import get_db  # noqa: E402
from server.main import app  # noqa: E402


async def _noop_loop() -> None:
    return None


@pytest.fixture
def mock_db() -> MagicMock:
    return MagicMock()


@pytest.fixture
def client(mock_db: MagicMock) -> Iterator[TestClient]:
    """FastAPI TestClient with mocked DB, startup bucket check, loops, and Redis teardown."""

    def _override_get_db() -> Iterator[MagicMock]:
        yield mock_db

    app.dependency_overrides[get_db] = _override_get_db
    mock_async_redis = AsyncMock()
    mock_sync_redis = MagicMock()
    try:
        with (
            patch("server.main.ensure_buckets"),
            patch("server.main.outbox_dispatcher_loop", _noop_loop),
            patch("server.main.retry_scheduler_loop", _noop_loop),
            patch("server.main.recovery_scheduler_loop", _noop_loop),
            patch("server.main.webhook_dispatcher_loop", _noop_loop),
            patch("server.main.async_redis_client", mock_async_redis),
            patch("server.main.redis_client", mock_sync_redis),
        ):
            with TestClient(app) as tc:
                yield tc
    finally:
        app.dependency_overrides.clear()
