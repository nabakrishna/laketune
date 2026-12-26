import math

from laketune.decision import roi_engine


def base_inputs(**overrides):
    inputs = {
        "small_file_count": 0,
        "data_file_count": 100,
        "total_delete_bytes": 0,
        "total_data_bytes": 1_000_000,
        "delete_file_count": 0,
        "manifest_file_count": 1,
        "manifest_depth": 1,
        "metadata_json_count": 1,
        "rolling_queries_24h": 0,
        "rolling_writes_1h": 0,
        "estimated_rewrite_bytes": 0,
        "free_volume_bytes": 10_000_000_000,
        "wa_ratio": 0.0,
        "wa_circuit_breaker_limit": 3.0,
        "lock_held": False,
        "seconds_since_last_write": 10_000,
        "writer_cooldown_seconds": 300,
        "seconds_since_last_compact": None,
        "cooldown_after_compact_seconds": 3600,
        "pinned_by_ref": False,
        "min_files_to_compact": 10,
        "compact_roi_threshold": 0.55,
        "has_multi_column_filter": False,
        "has_single_column_filter": False,
    }
    inputs.update(overrides)
    return inputs


def test_clamp01_bounds():
    assert roi_engine.clamp01(-5) == 0.0
    assert roi_engine.clamp01(5) == 1.0
    assert roi_engine.clamp01(0.5) == 0.5


def test_small_file_pressure_zero_files():
    assert roi_engine.compute_small_file_pressure(0, 0) == 0.0


def test_small_file_pressure_full_pressure():
    assert roi_engine.compute_small_file_pressure(100, 100) == 1.0


def test_small_file_pressure_partial():
    value = roi_engine.compute_small_file_pressure(25, 100)
    assert 0 < value < 1


def test_delete_bloat_by_bytes():
    value = roi_engine.compute_delete_bloat(1_000_000, 1_000_000, 0)
    assert value == 1.0


def test_delete_bloat_by_count():
    value = roi_engine.compute_delete_bloat(0, 1_000_000, 40)
    assert value == 1.0


def test_delete_bloat_zero():
    assert roi_engine.compute_delete_bloat(0, 1_000_000, 0) == 0.0


def test_manifest_bloat_by_file_count():
    assert roi_engine.compute_manifest_bloat(40, 0, 0) == 1.0


def test_manifest_bloat_by_depth():
    assert roi_engine.compute_manifest_bloat(0, 4, 0) == 1.0


def test_manifest_bloat_by_metadata_count():
    assert roi_engine.compute_manifest_bloat(0, 0, 100) == 1.0


def test_query_heat_zero_queries():
    assert roi_engine.compute_query_heat(0) == 0.0


def test_query_heat_max_queries():
    value = roi_engine.compute_query_heat(500)
    assert math.isclose(value, 1.0, abs_tol=1e-6)


def test_churn_penalty_clamped():
    assert roi_engine.compute_churn_penalty(60) == 1.0
    assert roi_engine.compute_churn_penalty(0) == 0.0


def test_temp_spike_penalty_clamped():
    assert roi_engine.compute_temp_spike_penalty(100, 10) == 1.0
    assert roi_engine.compute_temp_spike_penalty(0, 10) == 0.0


def test_compute_roi_floor_and_ceiling():
    assert roi_engine.compute_roi(0, 0, 0, 0, 1, 1) == 0.0
    assert roi_engine.compute_roi(1, 1, 1, 1, 0, 0) == 1.0


def test_select_strategy_delete_rewrite():
    assert roi_engine.select_strategy(0.1, 0.7, 0.0, 0.0, False, False) == "DELETE_REWRITE"


def test_select_strategy_manifest_only():
    assert roi_engine.select_strategy(0.1, 0.1, 0.7, 0.0, False, False) == "MANIFEST_ONLY"


def test_select_strategy_zorder():
    assert roi_engine.select_strategy(0.0, 0.0, 0.0, 0.8, True, False) == "ZORDER"


def test_select_strategy_sort():
    assert roi_engine.select_strategy(0.0, 0.0, 0.0, 0.8, False, True) == "SORT"


def test_select_strategy_binpack_default():
    assert roi_engine.select_strategy(0.0, 0.0, 0.0, 0.0, False, False) == "BINPACK"


def test_gate_wa_circuit_breaker():
    result = roi_engine.decide(base_inputs(wa_ratio=5.0))
    assert result["action"] == "WAIT"
    assert result["reason_codes"] == ["WA_CIRCUIT_BREAKER"]


def test_gate_lock_contended():
    result = roi_engine.decide(base_inputs(lock_held=True))
    assert result["action"] == "WAIT"
    assert result["reason_codes"] == ["LOCK_CONTENDED"]


def test_gate_low_disk_headroom():
    result = roi_engine.decide(
        base_inputs(estimated_rewrite_bytes=9_000_000_000, free_volume_bytes=1_000_000_000)
    )
    assert result["action"] == "WAIT"
    assert result["reason_codes"] == ["LOW_DISK_HEADROOM"]


def test_gate_hot_writer_cooldown():
    result = roi_engine.decide(base_inputs(seconds_since_last_write=10, writer_cooldown_seconds=300))
    assert result["action"] == "WAIT"
    assert result["reason_codes"] == ["HOT_WRITER_COOLDOWN"]


def test_gate_post_compact_cooldown():
    result = roi_engine.decide(
        base_inputs(seconds_since_last_compact=10, cooldown_after_compact_seconds=3600)
    )
    assert result["action"] == "SKIP"
    assert result["reason_codes"] == ["POST_COMPACT_COOLDOWN"]


def test_gate_post_compact_cooldown_bypassed_by_high_delete_bloat():
    result = roi_engine.decide(
        base_inputs(
            seconds_since_last_compact=10,
            cooldown_after_compact_seconds=3600,
            total_delete_bytes=1_000_000,
            total_data_bytes=1_000_000,
            small_file_count=0,
            data_file_count=100,
        )
    )
    assert result["reason_codes"] != ["POST_COMPACT_COOLDOWN"]


def test_gate_pinned_by_ref():
    result = roi_engine.decide(base_inputs(pinned_by_ref=True))
    assert result["action"] == "SKIP"
    assert result["reason_codes"] == ["PINNED_BY_REF"]


def test_gate_below_min_bloat_floor():
    result = roi_engine.decide(
        base_inputs(small_file_count=1, data_file_count=100, min_files_to_compact=10)
    )
    assert result["action"] == "SKIP"
    assert result["reason_codes"] == ["BELOW_MIN_BLOAT_FLOOR"]


def test_gate_compact_above_threshold():
    result = roi_engine.decide(
        base_inputs(
            small_file_count=90,
            data_file_count=100,
            min_files_to_compact=10,
            rolling_queries_24h=500,
        )
    )
    assert result["action"] == "COMPACT"
    assert result["strategy"] in {"BINPACK", "SORT", "ZORDER", "DELETE_REWRITE", "MANIFEST_ONLY"}


def test_gate_below_roi_threshold():
    result = roi_engine.decide(
        base_inputs(small_file_count=15, data_file_count=100, min_files_to_compact=10)
    )
    assert result["action"] == "SKIP"
    assert result["reason_codes"] == ["BELOW_ROI_THRESHOLD"]
