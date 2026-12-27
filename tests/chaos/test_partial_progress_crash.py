import uuid
from datetime import datetime, timedelta, timezone

from laketune.db import execute, fetch_all, fetch_one

STALE_HEARTBEAT_THRESHOLD_SECONDS = 600


def _make_synthetic_table():
    row = fetch_one(
        """
        INSERT INTO managed_tables (catalog_name, namespace_name, table_name)
        VALUES ('chaos_test', 'chaos_ns', %(name)s)
        RETURNING table_id
        """,
        {"name": f"crash_test_{uuid.uuid4().hex[:8]}"},
    )
    return row["table_id"]


def _cleanup(table_id):
    execute("DELETE FROM maintenance_runs WHERE table_id = %(t)s", {"t": str(table_id)})
    execute("DELETE FROM managed_tables WHERE table_id = %(t)s", {"t": str(table_id)})


def test_stale_running_run_is_detectable_by_heartbeat_age():
    table_id = _make_synthetic_table()
    try:
        stale_heartbeat = datetime.now(timezone.utc) - timedelta(seconds=STALE_HEARTBEAT_THRESHOLD_SECONDS + 60)
        execute(
            """
            INSERT INTO maintenance_runs (table_id, engine_name, phase, status, started_at, last_heartbeat_at)
            VALUES (%(t)s, 'chaos-test', 'REWRITE_DATA', 'RUNNING', %(hb)s, %(hb)s)
            """,
            {"t": str(table_id), "hb": stale_heartbeat},
        )
        stale_runs = fetch_all(
            """
            SELECT run_id FROM maintenance_runs
            WHERE table_id = %(t)s AND status = 'RUNNING'
              AND last_heartbeat_at < NOW() - make_interval(secs => %(threshold)s)
            """,
            {"t": str(table_id), "threshold": STALE_HEARTBEAT_THRESHOLD_SECONDS},
        )
        assert len(stale_runs) == 1
    finally:
        _cleanup(table_id)


def test_fresh_running_run_is_not_flagged_stale():
    table_id = _make_synthetic_table()
    try:
        execute(
            """
            INSERT INTO maintenance_runs (table_id, engine_name, phase, status, started_at, last_heartbeat_at)
            VALUES (%(t)s, 'chaos-test', 'REWRITE_DATA', 'RUNNING', NOW(), NOW())
            """,
            {"t": str(table_id)},
        )
        stale_runs = fetch_all(
            """
            SELECT run_id FROM maintenance_runs
            WHERE table_id = %(t)s AND status = 'RUNNING'
              AND last_heartbeat_at < NOW() - make_interval(secs => %(threshold)s)
            """,
            {"t": str(table_id), "threshold": STALE_HEARTBEAT_THRESHOLD_SECONDS},
        )
        assert len(stale_runs) == 0
    finally:
        _cleanup(table_id)
