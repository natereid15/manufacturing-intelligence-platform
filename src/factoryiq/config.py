"""Environment-backed application settings."""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    """Connection settings shared by local services and application components."""

    postgres_db: str = "factoryiq"
    postgres_user: str = "factoryiq"
    postgres_password: str = "factoryiq_local_only"
    postgres_host: str = "localhost"
    postgres_port: int = 5432
    kafka_bootstrap_servers: str = "localhost:9092"
    minio_root_user: str = "factoryiq"
    minio_root_password: str = "factoryiq_local_only"
    s3_endpoint_url: str = "http://localhost:9000"
    s3_bucket: str = "factoryiq"
    s3_access_key: str = "factoryiq"
    s3_secret_key: str = "factoryiq_local_only"

    def __post_init__(self) -> None:
        if not 1 <= self.postgres_port <= 65535:
            raise ValueError("POSTGRES_PORT must be between 1 and 65535")

        required_values = {
            "POSTGRES_DB": self.postgres_db,
            "POSTGRES_USER": self.postgres_user,
            "POSTGRES_PASSWORD": self.postgres_password,
            "POSTGRES_HOST": self.postgres_host,
            "KAFKA_BOOTSTRAP_SERVERS": self.kafka_bootstrap_servers,
            "MINIO_ROOT_USER": self.minio_root_user,
            "MINIO_ROOT_PASSWORD": self.minio_root_password,
            "S3_ENDPOINT_URL": self.s3_endpoint_url,
            "S3_BUCKET": self.s3_bucket,
            "S3_ACCESS_KEY": self.s3_access_key,
            "S3_SECRET_KEY": self.s3_secret_key,
        }
        missing = [name for name, value in required_values.items() if not value.strip()]
        if missing:
            raise ValueError(f"Settings must not be empty: {', '.join(missing)}")

    @classmethod
    def from_env(cls, environ: Mapping[str, str] | None = None) -> Settings:
        """Create settings from process environment variables or a supplied mapping."""
        values = os.environ if environ is None else environ
        try:
            postgres_port = int(values.get("POSTGRES_PORT", "5432"))
        except ValueError:
            raise ValueError("POSTGRES_PORT must be an integer") from None

        return cls(
            postgres_db=values.get("POSTGRES_DB", "factoryiq"),
            postgres_user=values.get("POSTGRES_USER", "factoryiq"),
            postgres_password=values.get("POSTGRES_PASSWORD", "factoryiq_local_only"),
            postgres_host=values.get("POSTGRES_HOST", "localhost"),
            postgres_port=postgres_port,
            kafka_bootstrap_servers=values.get(
                "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"
            ),
            minio_root_user=values.get("MINIO_ROOT_USER", "factoryiq"),
            minio_root_password=values.get("MINIO_ROOT_PASSWORD", "factoryiq_local_only"),
            s3_endpoint_url=values.get("S3_ENDPOINT_URL", "http://localhost:9000"),
            s3_bucket=values.get("S3_BUCKET", "factoryiq"),
            s3_access_key=values.get("S3_ACCESS_KEY", "factoryiq"),
            s3_secret_key=values.get("S3_SECRET_KEY", "factoryiq_local_only"),
        )
