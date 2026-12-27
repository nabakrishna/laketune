from laketune.db import fetch_all


def test_no_failed_audit_is_followed_by_succeeded_expire_snapshots():
    violations = fetch_all(
        """
        SELECT ia.run_id
        FROM integrity_audits ia
        JOIN maintenance_runs mr ON mr.run_id = ia.run_id
        WHERE ia.status = 'FAILED'
          AND EXISTS (
              SELECT 1 FROM maintenance_runs expire
              WHERE expire.table_id = mr.table_id
                AND expire.phase = 'EXPIRE_SNAPSHOTS'
                AND expire.status = 'SUCCEEDED'
                AND expire.started_at >= mr.started_at
                AND expire.started_at <= mr.started_at + INTERVAL '1 hour'
          )
        """
    )
    assert violations == []


def test_no_failed_audit_is_followed_by_succeeded_remove_orphans():
    violations = fetch_all(
        """
        SELECT ia.run_id
        FROM integrity_audits ia
        JOIN maintenance_runs mr ON mr.run_id = ia.run_id
        WHERE ia.status = 'FAILED'
          AND EXISTS (
              SELECT 1 FROM maintenance_runs orphans
              WHERE orphans.table_id = mr.table_id
                AND orphans.phase = 'REMOVE_ORPHANS'
                AND orphans.status = 'SUCCEEDED'
                AND orphans.started_at >= mr.started_at
                AND orphans.started_at <= mr.started_at + INTERVAL '1 hour'
          )
        """
    )
    assert violations == []
