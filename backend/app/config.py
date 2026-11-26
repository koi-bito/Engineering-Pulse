from functools import lru_cache
from typing import Literal

from pydantic import model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

DEFAULT_JWT_SECRET = "engineering-pulse-super-secret-jwt-key-minimum-32-bytes!"
DEFAULT_DRAIN_SECRET = "local-drain-secret"


class Settings(BaseSettings):
    """Application settings loaded from environment variables."""

    ENVIRONMENT: Literal["local", "production"] = "local"

    # Single source of truth for database connection; never derived from ENVIRONMENT.
    DATABASE_URL: str = "postgresql+asyncpg://postgres:postgres@localhost:5432/engineering_pulse"
    REDIS_URL: str = "redis://localhost:6379/0"
    KAFKA_BOOTSTRAP_SERVERS: str = "localhost:9092"
    ELASTICSEARCH_URL: str = "http://localhost:9200"
    ES_ENABLED: bool = True

    AWS_REGION: str = "us-east-1"
    AWS_ENDPOINT_URL: str | None = "http://localhost:4566"
    S3_BUCKET_NAME: str = "engineering-pulse-raw-events"

    CORS_ORIGINS: str = "http://localhost:5173"

    GITHUB_WEBHOOK_SECRET: str = ""
    JIRA_WEBHOOK_SECRET: str = ""
    WEBHOOK_RATE_LIMIT: str = "100/minute"

    # Authentication & JWT configuration (Phase 3A)
    JWT_SECRET: str = DEFAULT_JWT_SECRET
    JWT_LIFETIME_SECONDS: int = 900  # 15 minutes
    REFRESH_TOKEN_LIFETIME_SECONDS: int = 604800  # 7 days
    AUTH_LOGIN_RATE_LIMIT: str = "10/minute"
    AUTH_REFRESH_RATE_LIMIT: str = "30/minute"
    AUTH_REGISTER_RATE_LIMIT: str = "5/minute"
    DRAIN_SECRET: str = DEFAULT_DRAIN_SECRET

    model_config = SettingsConfigDict(
        env_file=(".env", "../.env"),
        env_file_encoding="utf-8",
        extra="ignore",
    )

    @model_validator(mode="after")
    def validate_production_secrets(self) -> "Settings":
        if self.ENVIRONMENT == "production":
            if (
                not self.JWT_SECRET
                or self.JWT_SECRET == DEFAULT_JWT_SECRET
                or len(self.JWT_SECRET.encode("utf-8")) < 32
            ):
                raise ValueError(
                    "JWT_SECRET must be set to a secure (>= 32-byte) value in production"
                )
            if not self.DRAIN_SECRET or self.DRAIN_SECRET == DEFAULT_DRAIN_SECRET:
                raise ValueError(
                    "DRAIN_SECRET must be set to a non-default value in production"
                )
        return self

    @property
    def cors_origins(self) -> list[str]:
        origins = [o.strip() for o in self.CORS_ORIGINS.split(",") if o.strip()]
        if self.ENVIRONMENT == "local" and "http://127.0.0.1:5173" not in origins:
            origins.append("http://127.0.0.1:5173")
        return origins

    @property
    def s3_endpoint_url(self) -> str | None:
        return self.AWS_ENDPOINT_URL if self.ENVIRONMENT == "local" else None


@lru_cache
def get_settings() -> Settings:
    return Settings()

