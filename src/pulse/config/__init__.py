"""Configuration loading.

Two sources, on purpose:

* ``defaults.yaml`` (or the file named by ``PULSE_CONFIG``) holds pipeline behaviour:
  generator parameters, session gap, data quality thresholds. It is versioned with the code.
* Environment variables hold deployment details: endpoints, credentials, bucket names.
  They change per environment and must never be committed.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from functools import lru_cache
from importlib import resources
from pathlib import Path
from typing import Any

import yaml


def _env(name: str, default: str) -> str:
    value = os.environ.get(name)
    return value if value not in (None, "") else default


@lru_cache(maxsize=4)
def load_pipeline_config(path: str | None = None) -> dict[str, Any]:
    """Load pipeline settings from YAML.

    Args:
        path: Optional explicit path. Falls back to ``PULSE_CONFIG`` and then to the
            packaged ``defaults.yaml``.

    Returns:
        The parsed configuration as a nested dict.
    """
    explicit = path or os.environ.get("PULSE_CONFIG")
    if explicit:
        text = Path(explicit).read_text(encoding="utf-8")
    else:
        text = resources.files("pulse.config").joinpath("defaults.yaml").read_text("utf-8")
    return yaml.safe_load(text)


@dataclass(frozen=True)
class Settings:
    """Deployment settings read from environment variables."""

    s3_endpoint: str = field(default_factory=lambda: _env("S3_ENDPOINT", "http://localhost:9000"))
    s3_access_key: str = field(default_factory=lambda: _env("S3_ACCESS_KEY", "pulse"))
    s3_secret_key: str = field(default_factory=lambda: _env("S3_SECRET_KEY", "pulse-secret-key"))
    s3_region: str = field(default_factory=lambda: _env("S3_REGION", "us-east-1"))
    lake_bucket: str = field(default_factory=lambda: _env("LAKE_BUCKET", "pulse-lake"))

    catalog_name: str = field(default_factory=lambda: _env("CATALOG_NAME", "lake"))
    catalog_type: str = field(default_factory=lambda: _env("CATALOG_TYPE", "jdbc"))
    catalog_host: str = field(default_factory=lambda: _env("CATALOG_HOST", "localhost"))
    catalog_port: int = field(default_factory=lambda: int(_env("CATALOG_PORT", "5432")))
    catalog_db: str = field(default_factory=lambda: _env("CATALOG_DB", "iceberg_catalog"))
    catalog_user: str = field(default_factory=lambda: _env("CATALOG_USER", "pulse"))
    catalog_password: str = field(default_factory=lambda: _env("CATALOG_PASSWORD", "pulse"))
    # Only used when catalog_type == "hadoop" (tests / local smoke runs).
    local_warehouse: str = field(default_factory=lambda: _env("LOCAL_WAREHOUSE", "./warehouse"))

    kafka_bootstrap: str = field(default_factory=lambda: _env("KAFKA_BOOTSTRAP", "localhost:29092"))
    kafka_topic: str = field(default_factory=lambda: _env("KAFKA_TOPIC", "user_events"))

    trino_host: str = field(default_factory=lambda: _env("TRINO_HOST", "localhost"))
    trino_port: int = field(default_factory=lambda: int(_env("TRINO_PORT", "8080")))
    trino_user: str = field(default_factory=lambda: _env("TRINO_USER", "pulse"))

    spark_master: str = field(default_factory=lambda: _env("SPARK_MASTER", "local[*]"))
    spark_driver_memory: str = field(default_factory=lambda: _env("SPARK_DRIVER_MEMORY", "1g"))
    spark_shuffle_partitions: int = field(
        default_factory=lambda: int(_env("SPARK_SHUFFLE_PARTITIONS", "8"))
    )
    checkpoint_dir: str = field(
        default_factory=lambda: _env("CHECKPOINT_DIR", "./checkpoints/ods_user_events")
    )

    alert_webhook_url: str = field(default_factory=lambda: _env("ALERT_WEBHOOK_URL", ""))

    @property
    def warehouse_uri(self) -> str:
        """Root URI for Iceberg table data."""
        if self.catalog_type == "hadoop":
            return str(Path(self.local_warehouse).resolve())
        return f"s3://{self.lake_bucket}/warehouse"

    @property
    def catalog_jdbc_url(self) -> str:
        """JDBC URL for the Postgres-backed Iceberg catalog."""
        return f"jdbc:postgresql://{self.catalog_host}:{self.catalog_port}/{self.catalog_db}"


def get_settings() -> Settings:
    """Return settings for the current environment."""
    return Settings()
