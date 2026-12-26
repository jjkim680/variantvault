"""Configuration loader for VariantVault environment variables."""

from __future__ import annotations

from functools import lru_cache
from urllib.parse import quote_plus

from pydantic_settings import BaseSettings, SettingsConfigDict

ONCOLOGY_GENES: list[str] = [
    "BRCA1",
    "BRCA2",
    "TP53",
    "ATM",
    "CHEK2",
    "PALB2",
    "PTEN",
    "MLH1",
    "MSH2",
    "MSH6",
    "PMS2",
    "APC",
]


class Settings(BaseSettings):
    """Application settings loaded from environment variables and `.env`."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # PostgreSQL
    postgres_user: str
    postgres_password: str
    postgres_db: str
    postgres_host: str = "localhost"
    postgres_port: int = 5432

    # S3-compatible Bronze store (RustFS / MinIO)
    minio_root_user: str
    minio_root_password: str
    minio_api_port: int = 9000
    minio_bucket_bronze: str = "bronze"
    s3_endpoint_host: str = "localhost"

    # NCBI E-utilities
    ncbi_email: str
    ncbi_api_key: str | None = None
    ncbi_retmax: int = 1000

    @property
    def postgres_dsn(self) -> str:
        """Build the PostgreSQL connection DSN string."""
        user = quote_plus(self.postgres_user)
        password = quote_plus(self.postgres_password)
        return (
            f"postgresql://{user}:{password}"
            f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
        )

    @property
    def s3_endpoint_url(self) -> str:
        """Build the HTTP endpoint URL for the S3-compatible Bronze store."""
        return f"http://{self.s3_endpoint_host}:{self.minio_api_port}"

    @property
    def ncbi_rate_limit_per_sec(self) -> int:
        """Return NCBI E-utilities max requests/sec based on API key presence."""
        if self.ncbi_api_key and self.ncbi_api_key.strip():
            return 10
        return 3


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return a cached Settings instance."""
    return Settings()
