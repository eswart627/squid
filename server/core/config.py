from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Application settings loaded from environment variables and .env."""

    model_config = SettingsConfigDict(env_file=".env")

    database_url: str
    redis_url: str
    redis_stream_name: str = "jobs"
    redis_consumer_group: str = "workers"

    # Hard JSON size caps (in UTF-8 bytes) — store large files in your own app storage.
    max_payload_bytes: int = 262_144
    max_result_bytes: int = 262_144

    # Retry scheduler defaults (exponential backoff with equal jitter).
    retry_base_delay_seconds: float = 2.0
    retry_max_delay_seconds: float = 60.0
    retry_poll_interval_seconds: float = 1.0

    # Lease & crash-recovery defaults.
    lease_duration_seconds: int = 30
    recovery_poll_interval_seconds: float = 2.0

    # Transactional outbox dispatcher interval.
    outbox_poll_interval_seconds: float = 0.5

    # Webhook delivery settings (secret is required with no hardcoded fallback).
    webhook_signing_secret: str
    webhook_timeout_seconds: float = 5.0
    webhook_max_attempts: int = 5
    webhook_poll_interval_seconds: float = 1.0


settings = Settings()
