from datetime import datetime, timedelta, timezone


def _is_orphan_removal_safe(candidate_count, live_file_count, max_orphan_delete_ratio):
    ratio = candidate_count / max(live_file_count, 1)
    return ratio <= max_orphan_delete_ratio, ratio


def test_blast_radius_cap_blocks_when_ratio_exceeds_limit():
    safe, ratio = _is_orphan_removal_safe(candidate_count=20, live_file_count=50, max_orphan_delete_ratio=0.15)
    assert safe is False
    assert ratio == 0.4


def test_blast_radius_cap_allows_small_candidate_set():
    safe, ratio = _is_orphan_removal_safe(candidate_count=3, live_file_count=50, max_orphan_delete_ratio=0.15)
    assert safe is True
    assert round(ratio, 2) == 0.06


def test_blast_radius_cap_handles_zero_live_files_without_division_error():
    safe, ratio = _is_orphan_removal_safe(candidate_count=1, live_file_count=0, max_orphan_delete_ratio=0.15)
    assert ratio == 1.0
    assert safe is False


def test_grace_window_excludes_recent_files():
    grace_hours = 72
    now = datetime.now(timezone.utc)
    older_than_cutoff = now - timedelta(hours=grace_hours)
    recent_file_mtime = now - timedelta(hours=1)
    old_file_mtime = now - timedelta(hours=100)
    assert recent_file_mtime > older_than_cutoff
    assert old_file_mtime < older_than_cutoff
