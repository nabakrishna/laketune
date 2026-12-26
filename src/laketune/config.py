import os
from dataclasses import dataclass


def _env(key, default=None, required=False):
    value = os.environ.get(key, default)
    if required and value is None:
        raise RuntimeError(f"missing required environment variable {key}")
    return value


@dataclass(frozen=True)
class Settings:
    postgres_host: str
    postgres_port: int
    postgres_user: str
    postgres_password: str
    postgres_db: str
    polaris_catalog_uri: str
    polaris_catalog_name: str
    polaris_client_id: str
    polaris_client_secret: str
    polaris_realm: str
    seaweedfs_s3_endpoint: str
    seaweedfs_access_key: str
    seaweedfs_secret_key: str
    warehouse_bucket: str
    expected_storage_prefix: str
    writer_cooldown_seconds: int
    cooldown_after_compact_seconds: int
    wa_circuit_breaker_limit: float
    compact_roi_threshold: float
    max_orphan_delete_ratio: float
    orphan_grace_hours: int
    toxiproxy_host: str
    toxiproxy_proxy_port: int
    toxiproxy_api_port: int

    @property
    def postgres_dsn(self):
        return (
            f"postgresql://{self.postgres_user}:{self.postgres_password}"
            f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
        )

    @property
    def warehouse_path(self):
        return f"s3://{self.warehouse_bucket}/"


def load_settings():
    return Settings(
        postgres_host=_env("POSTGRES_HOST", "postgres"),
        postgres_port=int(_env("POSTGRES_PORT", "5432")),
        postgres_user=_env("POSTGRES_USER", required=True),
        postgres_password=_env("POSTGRES_PASSWORD", required=True),
        postgres_db=_env("POSTGRES_DB", "laketune_telemetry"),
        polaris_catalog_uri=_env("POLARIS_CATALOG_URI", "http://polaris:8181/api/catalog"),
        polaris_catalog_name=_env("POLARIS_CATALOG_NAME", "laketune_catalog"),
        polaris_client_id=_env("POLARIS_CLIENT_ID", required=True),
        polaris_client_secret=_env("POLARIS_CLIENT_SECRET", required=True),
        polaris_realm=_env("POLARIS_REALM", "default-realm"),
        seaweedfs_s3_endpoint=_env("SEAWEEDFS_S3_ENDPOINT", "http://seaweedfs:8333"),
        seaweedfs_access_key=_env("SEAWEEDFS_ACCESS_KEY", required=True),
        seaweedfs_secret_key=_env("SEAWEEDFS_SECRET_KEY", required=True),
        warehouse_bucket=_env("WAREHOUSE_BUCKET", "laketune-warehouse"),
        expected_storage_prefix=_env("EXPECTED_STORAGE_PREFIX", "s3://laketune-warehouse/"),
        writer_cooldown_seconds=int(_env("WRITER_COOLDOWN_SECONDS", "300")),
        cooldown_after_compact_seconds=int(_env("COOLDOWN_AFTER_COMPACT_SECONDS", "3600")),
        wa_circuit_breaker_limit=float(_env("WA_CIRCUIT_BREAKER_LIMIT", "3.0")),
        compact_roi_threshold=float(_env("COMPACT_ROI_THRESHOLD", "0.55")),
        max_orphan_delete_ratio=float(_env("MAX_ORPHAN_DELETE_RATIO", "0.15")),
        orphan_grace_hours=int(_env("ORPHAN_GRACE_HOURS", "72")),
        toxiproxy_host=_env("TOXIPROXY_HOST", "toxiproxy"),
        toxiproxy_proxy_port=int(_env("TOXIPROXY_PROXY_PORT", "18333")),
        toxiproxy_api_port=int(_env("TOXIPROXY_API_PORT", "8474")),
    )
