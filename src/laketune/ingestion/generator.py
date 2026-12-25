import random
from datetime import datetime, timedelta, timezone

import pyarrow as pa
from pyiceberg.catalog import load_catalog
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import DayTransform, IdentityTransform
from pyiceberg.types import (
    DoubleType,
    LongType,
    NestedField,
    StringType,
    TimestampType,
)

from laketune.config import load_settings
from laketune.db import execute

ORDER_SCHEMA = Schema(
    NestedField(1, "order_id", LongType(), required=True),
    NestedField(2, "customer_region", StringType(), required=True),
    NestedField(3, "order_ts", TimestampType(), required=True),
    NestedField(4, "amount_usd", DoubleType(), required=True),
    NestedField(5, "status", StringType(), required=True),
)

ORDER_ARROW_SCHEMA = pa.schema(
    [
        pa.field("order_id", pa.int64(), nullable=False),
        pa.field("customer_region", pa.string(), nullable=False),
        pa.field("order_ts", pa.timestamp("us"), nullable=False),
        pa.field("amount_usd", pa.float64(), nullable=False),
        pa.field("status", pa.string(), nullable=False),
    ]
)

REGIONS_SKEWED = ["us-east"] * 85 + ["us-west", "eu-west", "ap-south"] * 5

MANDATORY_TABLE_PROPERTIES = {
    "format-version": "2",
    "commit.manifest.min-count-to-merge": "20",
    "commit.manifest.target-size-bytes": "8388608",
    "write.metadata.delete-after-commit.enabled": "true",
    "write.metadata.previous-versions-max": "50",
    "history.expire.min-snapshots-to-keep": "5",
    "commit.retry.num-retries": "8",
    "commit.retry.min-wait-ms": "250",
}


def _load_catalog(settings):
    return load_catalog(
        "polaris",
        **{
            "type": "rest",
            "uri": settings.polaris_catalog_uri,
            "credential": f"{settings.polaris_client_id}:{settings.polaris_client_secret}",
            "scope": "PRINCIPAL_ROLE:ALL",
            "header.Polaris-Realm": settings.polaris_realm,
            "header.X-Iceberg-Access-Delegation": "",
            "warehouse": settings.polaris_catalog_name,
            "s3.endpoint": settings.seaweedfs_s3_endpoint,
            "s3.access-key-id": settings.seaweedfs_access_key,
            "s3.secret-access-key": settings.seaweedfs_secret_key,
            "s3.path-style-access": "true",
            "s3.region": "us-east-1",
        },
    )


def _make_batch(start_order_id, row_count, skewed=True, start_ts=None):
    base_ts = (start_ts or datetime.now(timezone.utc)).replace(tzinfo=None)
    order_ids = list(range(start_order_id, start_order_id + row_count))
    region_pool = REGIONS_SKEWED if skewed else sorted(set(REGIONS_SKEWED))
    regions = [random.choice(region_pool) for _ in order_ids]
    timestamps = [base_ts + timedelta(seconds=i) for i in range(row_count)]
    amounts = [round(random.uniform(5.0, 500.0), 2) for _ in order_ids]
    statuses = [random.choice(["PLACED", "SHIPPED", "DELIVERED", "CANCELLED"]) for _ in order_ids]
    return pa.table(
        {
            "order_id": order_ids,
            "customer_region": regions,
            "order_ts": timestamps,
            "amount_usd": amounts,
            "status": statuses,
        },
        schema=ORDER_ARROW_SCHEMA,
    )


def create_managed_table(namespace, table_name, catalog_name="polaris"):
    settings = load_settings()
    catalog = _load_catalog(settings)
    catalog.create_namespace_if_not_exists(namespace)
    identifier = (namespace, table_name)
    spec = PartitionSpec(
        PartitionField(source_id=2, field_id=1000, transform=IdentityTransform(), name="customer_region"),
        PartitionField(source_id=3, field_id=1001, transform=DayTransform(), name="order_day"),
    )
    table = catalog.create_table_if_not_exists(
        identifier=identifier,
        schema=ORDER_SCHEMA,
        partition_spec=spec,
        properties=MANDATORY_TABLE_PROPERTIES,
    )
    execute(
        """
        INSERT INTO managed_tables (catalog_name, namespace_name, table_name, expected_storage_prefix)
        VALUES (%(catalog_name)s, %(namespace_name)s, %(table_name)s, %(prefix)s)
        ON CONFLICT (catalog_name, namespace_name, table_name) DO NOTHING
        """,
        {
            "catalog_name": catalog_name,
            "namespace_name": ".".join(namespace) if isinstance(namespace, (list, tuple)) else namespace,
            "table_name": table_name,
            "prefix": settings.expected_storage_prefix,
        },
    )
    return table


def seed_healthy_data(table, total_rows=50000, batch_size=5000):
    next_id = 1
    for _ in range(total_rows // batch_size):
        batch = _make_batch(next_id, batch_size, skewed=True)
        table.append(batch)
        next_id += batch_size


if __name__ == "__main__":
    tbl = create_managed_table(namespace="laketune_demo", table_name="orders")
    seed_healthy_data(tbl)
    print(f"seeded table with {len(tbl.scan().to_arrow())} rows")
