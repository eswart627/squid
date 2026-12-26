from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Application settings loaded from environment variables and .env."""

    model_config = SettingsConfigDict(env_file=".env")

    database_url: str
    redis_url: str
    redis_stream_name: str = "jobs"


settings = Settings()
