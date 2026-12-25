import random

import pyarrow as pa
from pyiceberg.expressions import EqualTo
from pyiceberg.types import StringType

from laketune.config import load_settings
from laketune.ingestion.generator import _load_catalog, _make_batch

MOR_PROPERTIES = {
    "write.delete.mode": "merge-on-read",
    "write.update.mode": "merge-on-read",
    "write.merge.mode": "merge-on-read",
}


def _get_table(namespace, table_name):
    settings = load_settings()
    catalog = _load_catalog(settings)
    return catalog.load_table((namespace, table_name))


def storm_small_files(namespace, table_name, file_count=200, rows_per_file=20):
    table = _get_table(namespace, table_name)
    next_id = 10_000_000
    for _ in range(file_count):
        batch = _make_batch(next_id, rows_per_file, skewed=True)
        table.append(batch)
        next_id += rows_per_file
    return table


def enable_merge_on_read(namespace, table_name):
    table = _get_table(namespace, table_name)
    with table.transaction() as txn:
        txn.set_properties(**MOR_PROPERTIES)
    return table


def inject_deletes(namespace, table_name, status_to_delete="CANCELLED"):
    table = _get_table(namespace, table_name)
    table.delete(delete_filter=EqualTo("status", status_to_delete))
    return table


def evolve_schema_add_channel(namespace, table_name):
    table = _get_table(namespace, table_name)
    with table.update_schema() as update:
        update.add_column("sales_channel", StringType(), required=False)
    next_id = 20_000_000
    batch = _make_batch(next_id, 500, skewed=True)
    channels = [random.choice(["web", "mobile", "store"]) for _ in range(500)]
    batch = batch.append_column("sales_channel", pa.array(channels, type=pa.string()))
    table.append(batch)
    return table


if __name__ == "__main__":
    ns, tbl_name = "laketune_demo", "orders"
    storm_small_files(ns, tbl_name)
    enable_merge_on_read(ns, tbl_name)
    inject_deletes(ns, tbl_name)
    evolve_schema_add_channel(ns, tbl_name)
    print("fragmentation complete")
