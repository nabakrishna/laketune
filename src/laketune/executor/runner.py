import json
import os
import subprocess
import sys
import uuid
from datetime import datetime, timezone

from laketune.config import load_settings
from laketune.db import fetch_all, fetch_one
from laketune.decision import circuit_breaker, cost_model, roi_engine
from laketune.executor import authority_check, disk_guard, locks
from laketune.benchmark.duckdb_harness import run_benchmark_suite
from laketune.ingestion.generator import _load_catalog

SPARK_ENV_PASSTHROUGH = [
    "LAKETUNE_TABLE_ID",
    "LAKETUNE_CATALOG_NAME",
    "LAKETUNE_NAMESPACE",
    "LAKETUNE_TABLE_NAME",
    "LAKETUNE_PRE_SNAPSHOT_ID",
    "LAKETUNE_SNAPSHOT_RETENTION_HOURS",
    "LAKETUNE_RETAIN_LAST_SNAPSHOTS",
    "LAKETUNE_ORPHAN_GRACE_HOURS",
    "LAKETUNE_MAX_ORPHAN_DELETE_RATIO",
    "LAKETUNE_EXPECTED_STORAGE_PREFIX",
]
SPARK_RUN_TIMEOUT_SECONDS = 1800


def _load_managed_table(namespace, table_name, catalog_name="polaris"):
    row = fetch_one(
        """
        SELECT * FROM managed_tables
        WHERE catalog_name = %(c)s AND namespace_name = %(n)s AND table_name = %(t)s
        """,
        {"c": catalog_name, "n": namespace, "t": table_name},
    )
    if row is None:
        raise RuntimeError(f"{namespace}.{table_name} is not registered in managed_tables")
    return row


def _latest_partition_rows(table_id):
    return fetch_all(
        """
        SELECT * FROM partition_health_snapshots
        WHERE table_id = %(t)s
          AND collected_at = (SELECT MAX(collected_at) FROM partition_health_snapshots WHERE table_id = %(t)s)
        """,
        {"t": str(table_id)},
    )


def _estimate_rewrite_bytes(partition_rows):
    return sum(r["total_data_bytes"] for r in partition_rows)


def _file_uris(table):
    return [row["file_path"] for row in table.inspect.files().to_pylist()]


def _daily_bytes_used(table_id):
    row = fetch_one(
        """
        SELECT COALESCE(SUM(bytes_rewritten), 0) AS used
        FROM maintenance_runs
        WHERE table_id = %(t)s AND started_at >= date_trunc('day', NOW())
        """,
        {"t": str(table_id)},
    )
    return int(row["used"])


def _seconds_since_last_compact(table_id):
    row = fetch_one(
        """
        SELECT finished_at FROM maintenance_runs
        WHERE table_id = %(t)s AND phase = 'FULL_PIPELINE' AND status = 'SUCCEEDED'
        ORDER BY finished_at DESC LIMIT 1
        """,
        {"t": str(table_id)},
    )
    if row is None or row["finished_at"] is None:
        return None
    finished_at = row["finished_at"]
    if finished_at.tzinfo is None:
        finished_at = finished_at.replace(tzinfo=timezone.utc)
    return int((datetime.now(timezone.utc) - finished_at).total_seconds())


def _seconds_since_last_write(table):
    current_snapshot = table.current_snapshot()
    if current_snapshot is None:
        return None
    committed_at = datetime.fromtimestamp(current_snapshot.timestamp_ms / 1000, tz=timezone.utc)
    return int((datetime.now(timezone.utc) - committed_at).total_seconds())


def _persist_decisions(table_id, partition_rows, decisions):
    from laketune.decision.cost_model import (
        ensure_default_cost_model,
        estimate_monthly_storage_savings_usd,
        estimate_rewrite_cost_usd,
        get_active_cost_model,
    )

    cost_model_version = ensure_default_cost_model()
    model = get_active_cost_model()
    partition_lookup = {
        (p["partition_key"], p["partition_spec_id"]): p for p in partition_rows
    }

    for d in decisions:
        key = (d["partition_key"], d["partition_spec_id"])
        p = partition_lookup[key]
        estimated_rewrite_bytes = p["total_data_bytes"]
        estimated_cost = estimate_rewrite_cost_usd(estimated_rewrite_bytes, model)
        estimated_savings = estimate_monthly_storage_savings_usd(estimated_rewrite_bytes, model)
        priority_score = round(d["roi_score"] * max(estimated_rewrite_bytes, 0) / 1_000_000_000, 4)
        decision_inputs_json = json.dumps(
            {k: v for k, v in d.items() if k != "reason_codes"}, default=str
        )
        fetch_one(
            """
            INSERT INTO optimization_decisions (
                snapshot_record_id, table_id, partition_key, partition_spec_id,
                cost_model_version, policy_version, action, strategy, roi_score,
                small_file_pressure, delete_bloat_score, manifest_bloat_score,
                query_heat_score, churn_penalty, temp_spike_penalty,
                estimated_rewrite_bytes, estimated_modeled_savings_usd, estimated_modeled_cost_usd,
                priority_score, reason_codes, decision_inputs_json, is_dry_run
            ) VALUES (
                %(snapshot_record_id)s, %(table_id)s, %(partition_key)s, %(partition_spec_id)s,
                %(cost_model_version)s, %(policy_version)s, %(action)s, %(strategy)s, %(roi_score)s,
                %(small_file_pressure)s, %(delete_bloat_score)s, %(manifest_bloat_score)s,
                %(query_heat_score)s, %(churn_penalty)s, %(temp_spike_penalty)s,
                %(estimated_rewrite_bytes)s, %(estimated_modeled_savings_usd)s, %(estimated_modeled_cost_usd)s,
                %(priority_score)s, %(reason_codes)s, %(decision_inputs_json)s, %(is_dry_run)s
            )
            RETURNING decision_id
            """,
            {
                "snapshot_record_id": str(p["snapshot_record_id"]),
                "table_id": str(table_id),
                "partition_key": d["partition_key"],
                "partition_spec_id": d["partition_spec_id"],
                "cost_model_version": cost_model_version,
                "policy_version": "frozen_v1",
                "action": d["action"],
                "strategy": d["strategy"],
                "roi_score": d["roi_score"],
                "small_file_pressure": d["small_file_pressure"],
                "delete_bloat_score": d["delete_bloat_score"],
                "manifest_bloat_score": d["manifest_bloat_score"],
                "query_heat_score": d["query_heat_score"],
                "churn_penalty": d["churn_penalty"],
                "temp_spike_penalty": d["temp_spike_penalty"],
                "estimated_rewrite_bytes": estimated_rewrite_bytes,
                "estimated_modeled_savings_usd": estimated_savings,
                "estimated_modeled_cost_usd": estimated_cost,
                "priority_score": priority_score,
                "reason_codes": json.dumps(d["reason_codes"]),
                "decision_inputs_json": decision_inputs_json,
                "is_dry_run": False,
            },
        )


def _backfill_write_amplification(table_id, wa_ratio):
    row = fetch_one(
        """
        SELECT run_id FROM maintenance_runs
        WHERE table_id = %(t)s AND phase = 'FULL_PIPELINE'
        ORDER BY started_at DESC LIMIT 1
        """,
        {"t": str(table_id)},
    )
    if row is None:
        return
    fetch_one(
        """
        UPDATE maintenance_runs SET write_amplification_ratio = %(ratio)s
        WHERE run_id = %(run_id)s
        RETURNING run_id
        """,
        {"ratio": wa_ratio, "run_id": str(row["run_id"])},
    )


def _insert_run_row(table_id, phase, status, **fields):
    values = {"table_id": str(table_id), "engine_name": "python-orchestrator", "phase": phase, "status": status}
    values.update(fields)
    placeholders = ", ".join(f"%({k})s" for k in values.keys())
    column_list = ", ".join(values.keys())
    row = fetch_one(
        f"INSERT INTO maintenance_runs ({column_list}) VALUES ({placeholders}) RETURNING run_id",
        values,
    )
    return row["run_id"]


def _stop_orphaned_spark_container(container_name):
    subprocess.run(
        ["docker", "rm", "-f", container_name],
        capture_output=True,
        text=True,
        timeout=60,
    )


def _tail_text(value, limit=4000):
    if value is None:
        return ""
    if isinstance(value, bytes):
        value = value.decode("utf-8", errors="replace")
    return value[-limit:]


def _decide_for_partitions(
    managed,
    partition_rows,
    free_bytes,
    wa_ratio,
    lock_already_held,
    seconds_since_last_compact,
    seconds_since_last_write,
):
    dominant_cols = managed["dominant_filter_columns"] or []
    decisions = []
    for p in partition_rows:
        inputs = {
            "small_file_count": p["small_file_count"],
            "data_file_count": p["data_file_count"],
            "total_delete_bytes": p["total_delete_bytes"],
            "total_data_bytes": p["total_data_bytes"],
            "delete_file_count": p["delete_file_count"],
            "manifest_file_count": p["manifest_file_count"],
            "manifest_depth": p["manifest_depth"],
            "metadata_json_count": p["metadata_json_count"],
            "rolling_queries_24h": p["rolling_queries_24h"],
            "rolling_writes_1h": p["rolling_writes_1h"],
            "estimated_rewrite_bytes": p["total_data_bytes"],
            "free_volume_bytes": free_bytes,
            "wa_ratio": wa_ratio,
            "wa_circuit_breaker_limit": float(managed["wa_circuit_breaker_limit"]),
            "lock_held": lock_already_held,
            "seconds_since_last_write": seconds_since_last_write,
            "writer_cooldown_seconds": managed["writer_cooldown_seconds"],
            "seconds_since_last_compact": seconds_since_last_compact,
            "cooldown_after_compact_seconds": managed["cooldown_after_compact_seconds"],
            "pinned_by_ref": p["pinned_ref_count"] > 0,
            "min_files_to_compact": managed["min_files_to_compact"],
            "compact_roi_threshold": float(managed["compact_roi_threshold"]),
            "has_multi_column_filter": len(dominant_cols) > 1,
            "has_single_column_filter": len(dominant_cols) == 1,
        }
        decision = roi_engine.decide(inputs)
        decision["partition_key"] = p["partition_key"]
        decision["partition_spec_id"] = p["partition_spec_id"]
        decisions.append(decision)
    return decisions


def run_for_table(namespace, table_name, catalog_name="polaris"):
    settings = load_settings()
    managed = _load_managed_table(namespace, table_name, catalog_name)
    table_id = managed["table_id"]

    catalog = _load_catalog(settings)
    table = catalog.load_table((namespace, table_name))

    partition_rows = _latest_partition_rows(table_id)
    if not partition_rows:
        return {"table_id": str(table_id), "executed": False, "reason": "NO_PARTITION_STATS"}

    current_snapshot = table.current_snapshot()
    if current_snapshot is None:
        return {"table_id": str(table_id), "executed": False, "reason": "TABLE_HAS_NO_SNAPSHOTS"}
    pre_snapshot_id = current_snapshot.snapshot_id

    free_bytes = disk_guard.free_volume_bytes("/")
    lock_already_held = locks.is_locked(table_id)
    net_new_24h = max((r["rolling_net_new_bytes_24h"] for r in partition_rows), default=1) or 1
    wa_ratio = circuit_breaker.compute_wa_ratio_for_table(table_id, net_new_24h)
    seconds_since_last_compact = _seconds_since_last_compact(table_id)
    seconds_since_last_write = _seconds_since_last_write(table)

    decisions = _decide_for_partitions(
        managed,
        partition_rows,
        free_bytes,
        wa_ratio,
        lock_already_held,
        seconds_since_last_compact,
        seconds_since_last_write,
    )
    _persist_decisions(table_id, partition_rows, decisions)

    to_compact = [d for d in decisions if d["action"] == "COMPACT"]
    if not to_compact:
        return {"table_id": str(table_id), "decisions": decisions, "executed": False, "reason": "NO_PARTITION_ELIGIBLE"}

    if lock_already_held:
        return {"table_id": str(table_id), "decisions": decisions, "executed": False, "reason": "LOCK_CONTENDED"}

    estimated_rewrite_bytes = _estimate_rewrite_bytes(partition_rows)
    headroom_ok, _ = disk_guard.has_headroom(estimated_rewrite_bytes)
    if not headroom_ok:
        return {"table_id": str(table_id), "decisions": decisions, "executed": False, "reason": "LOW_DISK_HEADROOM"}

    authority_ok, mismatched = authority_check.check_authority(
        _file_uris(table), managed["expected_storage_prefix"]
    )
    if not authority_ok:
        return {
            "table_id": str(table_id),
            "decisions": decisions,
            "executed": False,
            "reason": "AUTHORITY_MISMATCH",
            "mismatched": mismatched,
        }

    daily_used = _daily_bytes_used(table_id)
    if daily_used + estimated_rewrite_bytes > managed["max_daily_rewrite_bytes"]:
        return {"table_id": str(table_id), "decisions": decisions, "executed": False, "reason": "DAILY_QUOTA_EXCEEDED"}

    cost_model.ensure_default_cost_model()

    with locks.table_lock(table_id) as acquired:
        if not acquired:
            return {"table_id": str(table_id), "decisions": decisions, "executed": False, "reason": "LOCK_CONTENDED"}

        pipeline_run_id = _insert_run_row(
            table_id,
            "PRECHECK",
            "SUCCEEDED",
            pre_snapshot_id=pre_snapshot_id,
            finished_at=datetime.now(timezone.utc),
        )

        try:
            run_benchmark_suite(namespace, table_name, pipeline_run_id, "BEFORE", catalog_name=catalog_name)
        except Exception as exc:
            print(f"BEFORE benchmark suite failed (continuing): {exc}", file=sys.stderr)

        project_dir = os.environ.get("LAKETUNE_PROJECT_DIR", "/app/project")
        compose_file = f"{project_dir}/docker-compose.yml"
        container_name = f"laketune-spark-{str(table_id)[:8]}-{uuid.uuid4().hex[:8]}"

        spark_env = dict(os.environ)
        spark_env.update({
            "LAKETUNE_TABLE_ID": str(table_id),
            "LAKETUNE_CATALOG_NAME": settings.polaris_catalog_name,
            "LAKETUNE_NAMESPACE": namespace,
            "LAKETUNE_TABLE_NAME": table_name,
            "LAKETUNE_PRE_SNAPSHOT_ID": str(pre_snapshot_id),
            "LAKETUNE_SNAPSHOT_RETENTION_HOURS": str(managed["snapshot_retention_hours"]),
            "LAKETUNE_RETAIN_LAST_SNAPSHOTS": str(managed["retain_last_snapshots"]),
            "LAKETUNE_ORPHAN_GRACE_HOURS": str(managed["orphan_grace_hours"]),
            "LAKETUNE_MAX_ORPHAN_DELETE_RATIO": str(managed["max_orphan_delete_ratio"]),
            "LAKETUNE_EXPECTED_STORAGE_PREFIX": managed["expected_storage_prefix"],
        })

        command = [
            "docker",
            "compose",
            "-f",
            compose_file,
            "--project-directory",
            project_dir,
            "run",
            "--rm",
            "--name",
            container_name,
        ]
        for key in SPARK_ENV_PASSTHROUGH:
            command += ["-e", key]
        command.append("spark-compactor")

        try:
            result = subprocess.run(
                command,
                env=spark_env,
                capture_output=True,
                text=True,
                timeout=SPARK_RUN_TIMEOUT_SECONDS,
            )
        except subprocess.TimeoutExpired as exc:
            _stop_orphaned_spark_container(container_name)
            _insert_run_row(
                table_id,
                "FULL_PIPELINE",
                "FAILED",
                pre_snapshot_id=pre_snapshot_id,
                error_class="TimeoutExpired",
                error_message=f"spark-compactor ({container_name}) exceeded {SPARK_RUN_TIMEOUT_SECONDS}s and was force-removed",
                finished_at=datetime.now(timezone.utc),
            )
            return {
                "table_id": str(table_id),
                "decisions": decisions,
                "executed": True,
                "status": "TIMEOUT",
                "spark_stdout_tail": _tail_text(exc.stdout),
                "spark_stderr_tail": _tail_text(exc.stderr),
            }

        status = "SUCCEEDED" if result.returncode == 0 else "FAILED"

        if status == "SUCCEEDED":
            try:
                run_benchmark_suite(namespace, table_name, pipeline_run_id, "AFTER", catalog_name=catalog_name)
            except Exception as exc:
                print(f"AFTER benchmark suite failed (non-fatal): {exc}", file=sys.stderr)
            try:
                _backfill_write_amplification(table_id, wa_ratio)
            except Exception as exc:
                print(f"write_amplification_ratio backfill failed (non-fatal): {exc}", file=sys.stderr)

        return {
            "table_id": str(table_id),
            "decisions": decisions,
            "executed": True,
            "status": status,
            "run_id": str(pipeline_run_id),
            "spark_returncode": result.returncode,
            "spark_stdout_tail": _tail_text(result.stdout),
            "spark_stderr_tail": _tail_text(result.stderr),
        }


if __name__ == "__main__":
    namespace = sys.argv[1] if len(sys.argv) > 1 else "laketune_demo"
    table_name = sys.argv[2] if len(sys.argv) > 2 else "orders"
    outcome = run_for_table(namespace, table_name)
    print(json.dumps(outcome, default=str, indent=2))
