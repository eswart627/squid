from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Application settings loaded from environment variables and .env."""

    model_config = SettingsConfigDict(env_file=".env")

    database_url: str
    redis_url: str
    redis_stream_name: str = "jobs"
    redis_consumer_group: str = "workers"

    # S3-compatible object storage (MinIO locally; S3 / R2 / GCS in production).
    s3_endpoint_url: str = "http://localhost:9000"
    s3_access_key: str
    s3_secret_key: str
    s3_inputs_bucket: str = "squid-inputs"
    s3_results_bucket: str = "squid-results"
    s3_region: str = "us-east-1"
    s3_presign_expires_seconds: int = 900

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
