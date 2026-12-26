import json
import time
from collections import defaultdict
from datetime import datetime, timezone

from laketune.config import load_settings
from laketune.db import execute, fetch_one
from laketune.ingestion.generator import _load_catalog

SIZE_BUCKETS = [
    ("0_1mb", 0, 1_048_576),
    ("1_8mb", 1_048_576, 8_388_608),
    ("8_32mb", 8_388_608, 33_554_432),
    ("32_128mb", 33_554_432, 134_217_728),
    ("128_512mb", 134_217_728, 536_870_912),
    ("512mb_plus", 536_870_912, None),
]


def _bucket_for(size_bytes):
    for name, lo, hi in SIZE_BUCKETS:
        if size_bytes >= lo and (hi is None or size_bytes < hi):
            return name
    return SIZE_BUCKETS[-1][0]


def _percentile(sorted_sizes, pct):
    if not sorted_sizes:
        return 0
    idx = min(len(sorted_sizes) - 1, int(len(sorted_sizes) * pct))
    return sorted_sizes[idx]


def _as_utc(dt):
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt


def _partition_key_string(partition_fields, partition_struct):
    parts = []
    for field_name in partition_fields:
        value = partition_struct.get(field_name)
        parts.append(f"{field_name}={value}")
    return "/".join(parts)


def _table_level_stats(table):
    manifests = table.inspect.manifests().to_pylist()
    refs = table.inspect.refs().to_pylist()
    snapshots = table.inspect.snapshots().to_pylist()

    manifest_file_count = len(manifests)
    distinct_partition_specs = {m["partition_spec_id"] for m in manifests} if manifests else {0}
    manifest_depth = (
        round(manifest_file_count / max(len(distinct_partition_specs), 1))
        if manifests
        else 0
    )
    pinned_ref_count = sum(1 for r in refs if r["name"] != "main")
    live_snapshot_count = len(snapshots)

    schema_id_set = sorted({s.schema_id for s in table.metadata.schemas})

    stats_files = table.metadata.statistics or []
    puffin_file_count = len(stats_files)
    stats_staleness_hours = None
    if stats_files:
        latest_stats_snapshot_id = stats_files[-1].snapshot_id
        matching = [s for s in snapshots if s["snapshot_id"] == latest_stats_snapshot_id]
        if matching:
            stats_ts = _as_utc(matching[0]["committed_at"])
            stats_staleness_hours = round(
                (datetime.now(timezone.utc) - stats_ts).total_seconds() / 3600, 2
            )

    now = datetime.now(timezone.utc)
    writes_1h = sum(
        1 for s in snapshots if (now - _as_utc(s["committed_at"])).total_seconds() <= 3600
    )
    net_new_bytes_24h = 0
    for s in snapshots:
        if (now - _as_utc(s["committed_at"])).total_seconds() <= 86400:
            raw_summary = s.get("summary")
            summary = raw_summary if isinstance(raw_summary, dict) else dict(raw_summary or [])
            added = int(summary.get("added-files-size", 0) or 0)
            removed = int(summary.get("removed-files-size", 0) or 0)
            net_new_bytes_24h += max(added - removed, 0)

    return {
        "manifest_file_count": manifest_file_count,
        "manifest_depth": manifest_depth,
        "pinned_ref_count": pinned_ref_count,
        "live_snapshot_count": live_snapshot_count,
        "schema_id_set": schema_id_set,
        "puffin_file_count": puffin_file_count,
        "stats_staleness_hours": stats_staleness_hours,
        "rolling_writes_1h": writes_1h,
        "rolling_net_new_bytes_24h": net_new_bytes_24h,
    }


def collect_partition_stats(namespace, table_name, catalog_name="polaris"):
    started = time.monotonic()
    settings = load_settings()
    catalog = _load_catalog(settings)
    identifier = (namespace, table_name)
    table = catalog.load_table(identifier)

    managed_row = fetch_one(
        """
        SELECT table_id, small_file_threshold_bytes
        FROM managed_tables
        WHERE catalog_name = %(catalog_name)s
          AND namespace_name = %(namespace_name)s
          AND table_name = %(table_name)s
        """,
        {
            "catalog_name": catalog_name,
            "namespace_name": namespace,
            "table_name": table_name,
        },
    )
    if managed_row is None:
        raise RuntimeError(f"table {namespace}.{table_name} is not registered in managed_tables")

    table_id = managed_row["table_id"]
    small_file_threshold_bytes = managed_row["small_file_threshold_bytes"]

    current_snapshot = table.current_snapshot()
    current_snapshot_id = current_snapshot.snapshot_id if current_snapshot else None
    seconds_since_last_write = None
    if current_snapshot is not None:
        committed_at = datetime.fromtimestamp(current_snapshot.timestamp_ms / 1000, tz=timezone.utc)
        seconds_since_last_write = int((datetime.now(timezone.utc) - committed_at).total_seconds())

    partition_field_names = [f.name for f in table.spec().fields]

    files_table = table.inspect.files()
    rows = files_table.to_pylist()

    grouped = defaultdict(lambda: {
        "data_files": [],
        "pos_delete_files": [],
        "eq_delete_files": [],
        "spec_id": None,
    })

    for row in rows:
        spec_id = row.get("spec_id", 0)
        partition_struct = row.get("partition") or {}
        key = (_partition_key_string(partition_field_names, partition_struct), spec_id)
        bucket = grouped[key]
        bucket["spec_id"] = spec_id
        content = row.get("content", 0)
        size_bytes = row.get("file_size_in_bytes", 0)
        if content == 0:
            bucket["data_files"].append(size_bytes)
        elif content == 1:
            bucket["pos_delete_files"].append(size_bytes)
        elif content == 2:
            bucket["eq_delete_files"].append(size_bytes)

    table_level = _table_level_stats(table)

    partition_rows = []
    for (partition_key, spec_id), bucket in grouped.items():
        data_sizes = sorted(bucket["data_files"])
        pos_sizes = bucket["pos_delete_files"]
        eq_sizes = bucket["eq_delete_files"]
        data_file_count = len(data_sizes)
        small_file_count = sum(1 for s in data_sizes if s < small_file_threshold_bytes)
        total_data_bytes = sum(data_sizes)
        avg_file_size_bytes = int(total_data_bytes / data_file_count) if data_file_count else 0
        histogram = defaultdict(int)
        for s in data_sizes:
            histogram[_bucket_for(s)] += 1

        partition_rows.append({
            "table_id": table_id,
            "iceberg_snapshot_id": current_snapshot_id,
            "partition_key": partition_key or "UNPARTITIONED",
            "partition_spec_id": spec_id,
            "data_file_count": data_file_count,
            "small_file_count": small_file_count,
            "total_data_bytes": total_data_bytes,
            "avg_file_size_bytes": avg_file_size_bytes,
            "p50_file_size_bytes": _percentile(data_sizes, 0.50),
            "p90_file_size_bytes": _percentile(data_sizes, 0.90),
            "delete_file_count": len(pos_sizes) + len(eq_sizes),
            "pos_delete_file_count": len(pos_sizes),
            "eq_delete_file_count": len(eq_sizes),
            "total_delete_bytes": sum(pos_sizes) + sum(eq_sizes),
            "manifest_file_count": table_level["manifest_file_count"],
            "manifest_depth": table_level["manifest_depth"],
            "metadata_json_count": len(table.metadata.metadata_log) + 1,
            "live_snapshot_count": table_level["live_snapshot_count"],
            "pinned_ref_count": table_level["pinned_ref_count"],
            "puffin_file_count": table_level["puffin_file_count"],
            "stats_staleness_hours": table_level["stats_staleness_hours"],
            "avg_files_pruned_ratio": None,
            "seconds_since_last_write": seconds_since_last_write,
            "rolling_queries_24h": 0,
            "rolling_writes_1h": table_level["rolling_writes_1h"],
            "rolling_net_new_bytes_24h": table_level["rolling_net_new_bytes_24h"],
            "size_histogram_json": dict(histogram),
            "schema_id_set": table_level["schema_id_set"],
            "advisor_flags_json": [],
        })

    elapsed = time.monotonic() - started
    return partition_rows, elapsed


def persist_partition_stats(partition_rows):
    collected_at = datetime.now(timezone.utc)
    snapshot_record_ids = []
    for row in partition_rows:
        result = fetch_one(
            """
            INSERT INTO partition_health_snapshots (
                collected_at, table_id, iceberg_snapshot_id, partition_key, partition_spec_id,
                data_file_count, small_file_count, total_data_bytes, avg_file_size_bytes,
                p50_file_size_bytes, p90_file_size_bytes, delete_file_count,
                pos_delete_file_count, eq_delete_file_count, total_delete_bytes,
                manifest_file_count, manifest_depth, metadata_json_count,
                live_snapshot_count, pinned_ref_count, puffin_file_count,
                stats_staleness_hours, avg_files_pruned_ratio, seconds_since_last_write,
                rolling_queries_24h, rolling_writes_1h, rolling_net_new_bytes_24h,
                size_histogram_json, schema_id_set, advisor_flags_json
            ) VALUES (
                %(collected_at)s, %(table_id)s, %(iceberg_snapshot_id)s, %(partition_key)s, %(partition_spec_id)s,
                %(data_file_count)s, %(small_file_count)s, %(total_data_bytes)s, %(avg_file_size_bytes)s,
                %(p50_file_size_bytes)s, %(p90_file_size_bytes)s, %(delete_file_count)s,
                %(pos_delete_file_count)s, %(eq_delete_file_count)s, %(total_delete_bytes)s,
                %(manifest_file_count)s, %(manifest_depth)s, %(metadata_json_count)s,
                %(live_snapshot_count)s, %(pinned_ref_count)s, %(puffin_file_count)s,
                %(stats_staleness_hours)s, %(avg_files_pruned_ratio)s, %(seconds_since_last_write)s,
                %(rolling_queries_24h)s, %(rolling_writes_1h)s, %(rolling_net_new_bytes_24h)s,
                %(size_histogram_json)s, %(schema_id_set)s, %(advisor_flags_json)s
            )
            RETURNING snapshot_record_id
            """,
            {
                **row,
                "size_histogram_json": json.dumps(row["size_histogram_json"]),
                "schema_id_set": json.dumps(row["schema_id_set"]),
                "collected_at": collected_at,
                "advisor_flags_json": json.dumps(row["advisor_flags_json"]),
            },
        )
        snapshot_record_ids.append(result["snapshot_record_id"])
    return snapshot_record_ids


if __name__ == "__main__":
    from laketune.collector.partition_advisor import annotate

    partition_rows, elapsed = collect_partition_stats("laketune_demo", "orders")
    partition_rows = annotate(partition_rows)
    ids = persist_partition_stats(partition_rows)
    print(f"collected {len(partition_rows)} partitions in {elapsed:.3f}s, inserted {len(ids)} rows")
