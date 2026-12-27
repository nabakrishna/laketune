import hashlib
import json
import os
import statistics
import sys
import tempfile
import time
import urllib.error
import urllib.request
from datetime import UTC, datetime, timedelta

import duckdb

from laketune.config import load_settings
from laketune.db import execute, fetch_one
from laketune.decision.cost_model import (
    ensure_default_cost_model,
    estimate_query_api_cost_usd,
    estimate_ttfb_penalty_ms,
    get_active_cost_model,
)

QUERY_NAMES = [
    "partition_point_lookup",
    "partition_day_range_agg",
    "full_table_aggregate",
    "cross_partition_filter",
]

QUERIES_SQL_PATH = os.path.join(os.path.dirname(__file__), "queries.sql")
CATALOG_ALIAS = "laketune_catalog"
WARMUP_ITERATIONS = 1
MEASURED_ITERATIONS = 5


def _ensure_extension(con, name):
    row = con.execute(
        "SELECT installed, loaded FROM duckdb_extensions() WHERE extension_name = ?",
        [name],
    ).fetchone()
    if row is None or not row[0]:
        con.execute(f"INSTALL {name}")
    if row is None or not row[1]:
        con.execute(f"LOAD {name}")


def _ensure_toxiproxy_toxic(settings):
    toxics_url = f"http://{settings.toxiproxy_host}:{settings.toxiproxy_api_port}/proxies/seaweedfs_s3_ttfb/toxics"
    try:
        with urllib.request.urlopen(toxics_url, timeout=5) as resp:
            existing = json.loads(resp.read())
    except Exception as exc:
        raise RuntimeError(f"could not reach Toxiproxy API at {toxics_url}: {exc}") from exc

    if any(t.get("name") == "ttfb_latency" for t in existing):
        return

    payload = json.dumps({
        "name": "ttfb_latency",
        "type": "latency",
        "stream": "downstream",
        "toxicity": 1.0,
        "attributes": {"latency": 25, "jitter": 0},
    }).encode()
    req = urllib.request.Request(
        toxics_url,
        data=payload,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            resp.read()
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"failed to register ttfb_latency toxic: HTTP {exc.code} {body}") from exc
    except (urllib.error.URLError, TimeoutError) as exc:
        raise RuntimeError(f"failed to register ttfb_latency toxic: {exc}") from exc


def _connect(settings, use_toxiproxy=False):
    con = duckdb.connect(database=":memory:")
    _ensure_extension(con, "iceberg")
    _ensure_extension(con, "httpfs")

    if use_toxiproxy:
        seaweedfs_host_port = f"{settings.toxiproxy_host}:{settings.toxiproxy_proxy_port}"
        use_ssl = "false"
    else:
        use_ssl = "true" if settings.seaweedfs_s3_endpoint.startswith("https://") else "false"
        seaweedfs_host_port = (
            settings.seaweedfs_s3_endpoint.replace("http://", "").replace("https://", "").rstrip("/")
        )

    oauth_uri = f"{settings.polaris_catalog_uri.rstrip('/')}/v1/oauth/tokens"

    con.execute(
        f"""
        CREATE SECRET laketune_storage (
            TYPE s3,
            KEY_ID '{settings.seaweedfs_access_key}',
            SECRET '{settings.seaweedfs_secret_key}',
            ENDPOINT '{seaweedfs_host_port}',
            URL_STYLE 'path',
            USE_SSL {use_ssl}
        )
        """
    )

    con.execute(
        f"""
        CREATE SECRET laketune_catalog_auth (
            TYPE iceberg,
            CLIENT_ID '{settings.polaris_client_id}',
            CLIENT_SECRET '{settings.polaris_client_secret}',
            OAUTH2_SCOPE 'PRINCIPAL_ROLE:ALL',
            OAUTH2_SERVER_URI '{oauth_uri}',
            EXTRA_HTTP_HEADERS MAP {{'Polaris-Realm': '{settings.polaris_realm}'}}
        )
        """
    )

    con.execute(
        f"""
        ATTACH '{settings.polaris_catalog_name}' AS {CATALOG_ALIAS} (
            TYPE iceberg,
            ENDPOINT '{settings.polaris_catalog_uri}',
            SECRET laketune_catalog_auth,
            ACCESS_DELEGATION_MODE 'none'
        )
        """
    )
    con.execute("SET enable_external_file_cache = false")
    return con


def _load_queries(namespace, table_name, snapshot_id=None):
    full_table = f"{CATALOG_ALIAS}.{namespace}.{table_name}"
    snapshot_clause = f" AT (VERSION => {int(snapshot_id)})" if snapshot_id is not None else ""
    range_end = datetime.now(UTC)
    range_start = range_end - timedelta(days=7)
    with open(QUERIES_SQL_PATH) as f:
        template = f.read()
    raw_statements = [s.strip() for s in template.split(";") if s.strip()]
    formatted = template.format(
        full_table=full_table,
        snapshot_clause=snapshot_clause,
        range_start=range_start.strftime("%Y-%m-%d %H:%M:%S"),
        range_end=range_end.strftime("%Y-%m-%d %H:%M:%S"),
    )
    formatted_statements = [s.strip() for s in formatted.split(";") if s.strip()]
    return list(zip(raw_statements, formatted_statements))


def _parse_int(value):
    if isinstance(value, (int, float)):
        return int(value)
    if isinstance(value, str):
        cleaned = value.replace(",", "").strip()
        if cleaned.isdigit():
            return int(cleaned)
    return 0


def _extract_profile_metrics(profile_json_path):
    try:
        with open(profile_json_path) as f:
            tree = json.load(f)
    except (OSError, json.JSONDecodeError):
        return 0, 0, 0

    io = tree.get("io") or {}
    bytes_read = _parse_int(io.get("total_bytes_read"))
    read_ops = _parse_int(io.get("total_read_operations"))
    files_scanned = 0

    def walk(node):
        nonlocal files_scanned
        if isinstance(node, dict):
            name = str(node.get("name") or "").upper()
            extra = node.get("extra_info") if isinstance(node.get("extra_info"), dict) else {}
            func = str(extra.get("Function") or "").upper()
            if "ICEBERG_SCAN" in name or func == "ICEBERG_SCAN":
                files_scanned += _parse_int(extra.get("Total Files Read"))
            for value in node.values():
                walk(value)
        elif isinstance(node, list):
            for item in node:
                walk(item)

    walk(tree)
    return files_scanned, bytes_read, read_ops


def _percentile(sorted_values, pct):
    if not sorted_values:
        return 0.0
    idx = min(len(sorted_values) - 1, int(len(sorted_values) * pct))
    return sorted_values[idx]


def _run_single_query(con, sql):
    with tempfile.NamedTemporaryFile(suffix=".json", delete=False) as profile_file:
        profile_path = profile_file.name
    try:
        con.execute("PRAGMA enable_profiling = 'json'")
        con.execute(f"PRAGMA profiling_output = '{profile_path}'")

        started = time.perf_counter()
        rows = con.execute(sql).fetchall()
        elapsed_ms = (time.perf_counter() - started) * 1000

        con.execute("PRAGMA disable_profiling")
        files_scanned, bytes_read, read_ops = _extract_profile_metrics(profile_path)
        return elapsed_ms, len(rows), files_scanned, bytes_read, read_ops
    finally:
        try:
            con.execute("PRAGMA disable_profiling")
        except duckdb.Error as exc:
            print(f"PRAGMA disable_profiling failed during cleanup: {exc}", file=sys.stderr)
        if os.path.exists(profile_path):
            os.remove(profile_path)


def run_benchmark_suite(
    namespace,
    table_name,
    run_id,
    stage,
    catalog_name="polaris",
    use_toxiproxy=False,
    snapshot_id=None,
):
    settings = load_settings()
    if use_toxiproxy:
        _ensure_toxiproxy_toxic(settings)
    con = _connect(settings, use_toxiproxy=use_toxiproxy)
    statements = _load_queries(namespace, table_name, snapshot_id=snapshot_id)
    measurement_source = "EMULATED_TTFB_LOCAL" if use_toxiproxy else "MEASURED_LOCAL_DUCKDB"

    results = []
    try:
        for query_name, (raw_sql, sql) in zip(QUERY_NAMES, statements):
            for _ in range(WARMUP_ITERATIONS):
                _run_single_query(con, sql)

            durations_ms = []
            rows_returned = 0
            files_scanned = 0
            bytes_read = 0
            read_ops = 0
            for _ in range(MEASURED_ITERATIONS):
                elapsed_ms, rows, fs, br, ops = _run_single_query(con, sql)
                durations_ms.append(elapsed_ms)
                rows_returned = rows
                files_scanned = max(files_scanned, fs)
                bytes_read = max(bytes_read, br)
                read_ops = max(read_ops, ops)

            sorted_durations = sorted(durations_ms)
            results.append({
                "query_name": query_name,
                "query_sql_hash": hashlib.sha256(raw_sql.encode()).hexdigest()[:32],
                "latency_mean_ms": round(statistics.mean(durations_ms), 3),
                "latency_p50_ms": round(_percentile(sorted_durations, 0.50), 3),
                "latency_p95_ms": round(_percentile(sorted_durations, 0.95), 3),
                "rows_returned": rows_returned,
                "files_scanned": files_scanned,
                "files_pruned": 0,
                "bytes_read": bytes_read,
                "delete_files_scanned": 0,
                "observed_s3_list_calls": 0,
                "observed_s3_get_calls": read_ops,
                "observed_s3_head_calls": 0,
            })
    finally:
        con.close()

    _persist_results(run_id, namespace, table_name, catalog_name, stage, results, measurement_source)
    return results


def _persist_results(
    run_id,
    namespace,
    table_name,
    catalog_name,
    stage,
    results,
    measurement_source="MEASURED_LOCAL_DUCKDB",
):
    row = fetch_one(
        "SELECT table_id FROM managed_tables WHERE catalog_name=%(c)s AND namespace_name=%(n)s AND table_name=%(t)s",
        {"c": catalog_name, "n": namespace, "t": table_name},
    )
    table_id = row["table_id"]
    cost_model_version = ensure_default_cost_model()
    cost_model = get_active_cost_model()

    for r in results:
        execute(
            """
            INSERT INTO query_benchmarks (
                run_id, table_id, cost_model_version, stage, query_name, query_sql_hash,
                engine_name, iterations, warmup_iterations, latency_mean_ms, latency_p50_ms,
                latency_p95_ms, rows_returned, files_scanned, files_pruned, bytes_read,
                delete_files_scanned, observed_s3_list_calls, observed_s3_get_calls,
                observed_s3_head_calls, modeled_cloud_api_cost_usd,
                modeled_ttfb_penalty_ms, measurement_source
            ) VALUES (
                %(run_id)s, %(table_id)s, %(cost_model_version)s, %(stage)s, %(query_name)s, %(query_sql_hash)s,
                'duckdb', %(iterations)s, %(warmup_iterations)s, %(latency_mean_ms)s, %(latency_p50_ms)s,
                %(latency_p95_ms)s, %(rows_returned)s, %(files_scanned)s, %(files_pruned)s, %(bytes_read)s,
                %(delete_files_scanned)s, %(observed_s3_list_calls)s, %(observed_s3_get_calls)s,
                %(observed_s3_head_calls)s, %(modeled_cloud_api_cost_usd)s,
                %(modeled_ttfb_penalty_ms)s, %(measurement_source)s
            )
            ON CONFLICT (run_id, stage, query_name, measurement_source) DO NOTHING
            """,
            {
                **r,
                "run_id": str(run_id),
                "table_id": str(table_id),
                "cost_model_version": cost_model_version,
                "stage": stage,
                "iterations": MEASURED_ITERATIONS,
                "warmup_iterations": WARMUP_ITERATIONS,
                "modeled_cloud_api_cost_usd": estimate_query_api_cost_usd(
                    r["observed_s3_list_calls"],
                    r["observed_s3_get_calls"],
                    r["observed_s3_head_calls"],
                    cost_model,
                ),
                "modeled_ttfb_penalty_ms": estimate_ttfb_penalty_ms(
                    r["observed_s3_get_calls"],
                    r["observed_s3_head_calls"],
                    cost_model,
                ),
                "measurement_source": measurement_source,
            },
        )
