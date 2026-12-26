import math

EPSILON = 1e-9


def clamp01(x):
    return max(0.0, min(1.0, x))


def compute_small_file_pressure(small_file_count, data_file_count):
    if data_file_count <= 0:
        return 0.0
    ratio_a = min(1.0, small_file_count / data_file_count)
    ratio_b = min(1.0, small_file_count / 50)
    return clamp01(ratio_a * ratio_b)


def compute_delete_bloat(total_delete_bytes, total_data_bytes, delete_file_count):
    denom = max(0.25 * total_data_bytes, 1)
    ratio_bytes = total_delete_bytes / denom
    ratio_count = delete_file_count / 20
    return clamp01(min(1.0, max(ratio_bytes, ratio_count)))


def compute_manifest_bloat(manifest_file_count, manifest_depth, metadata_json_count):
    a = manifest_file_count / 40
    b = manifest_depth / 4
    c = metadata_json_count / 100
    return clamp01(min(1.0, max(a, b, c)))


def compute_query_heat(rolling_queries_24h):
    value = math.log2(1 + rolling_queries_24h) / math.log2(501)
    return clamp01(min(1.0, value))


def compute_churn_penalty(rolling_writes_1h):
    return clamp01(min(1.0, rolling_writes_1h / 30))


def compute_temp_spike_penalty(estimated_rewrite_bytes, free_volume_bytes):
    denom = max(free_volume_bytes / 2.2, 1)
    return clamp01(min(1.0, estimated_rewrite_bytes / denom))


def compute_roi(S, D, M, H, C, T):
    raw = 0.35 * S + 0.30 * D + 0.15 * M + 0.20 * H - 0.25 * C - 0.20 * T
    return clamp01(raw)


def select_strategy(S, D, M, H, has_multi_column_filter, has_single_column_filter):
    if D >= 0.6 and S < 0.3:
        return "DELETE_REWRITE"
    if M >= 0.6 and S < 0.2 and D < 0.2:
        return "MANIFEST_ONLY"
    if H >= 0.7 and has_multi_column_filter:
        return "ZORDER"
    if H >= 0.7 and has_single_column_filter:
        return "SORT"
    return "BINPACK"


def _result(action, strategy, reason_codes, scores):
    return {"action": action, "strategy": strategy, "reason_codes": reason_codes, **scores}


def decide(inputs):
    S = compute_small_file_pressure(inputs["small_file_count"], inputs["data_file_count"])
    D = compute_delete_bloat(
        inputs["total_delete_bytes"], inputs["total_data_bytes"], inputs["delete_file_count"]
    )
    M = compute_manifest_bloat(
        inputs["manifest_file_count"], inputs["manifest_depth"], inputs["metadata_json_count"]
    )
    H = compute_query_heat(inputs["rolling_queries_24h"])
    C = compute_churn_penalty(inputs["rolling_writes_1h"])
    T = compute_temp_spike_penalty(inputs["estimated_rewrite_bytes"], inputs["free_volume_bytes"])
    roi = compute_roi(S, D, M, H, C, T)

    scores = {
        "small_file_pressure": S,
        "delete_bloat_score": D,
        "manifest_bloat_score": M,
        "query_heat_score": H,
        "churn_penalty": C,
        "temp_spike_penalty": T,
        "roi_score": roi,
    }

    if inputs["wa_ratio"] > inputs["wa_circuit_breaker_limit"]:
        return _result("WAIT", None, ["WA_CIRCUIT_BREAKER"], scores)

    if inputs["lock_held"]:
        return _result("WAIT", None, ["LOCK_CONTENDED"], scores)

    if inputs["free_volume_bytes"] < 2.2 * inputs["estimated_rewrite_bytes"]:
        return _result("WAIT", None, ["LOW_DISK_HEADROOM"], scores)

    if (
        inputs["seconds_since_last_write"] is not None
        and inputs["seconds_since_last_write"] < inputs["writer_cooldown_seconds"]
    ):
        return _result("WAIT", None, ["HOT_WRITER_COOLDOWN"], scores)

    if (
        inputs["seconds_since_last_compact"] is not None
        and inputs["seconds_since_last_compact"] < inputs["cooldown_after_compact_seconds"]
        and D < 0.7
    ):
        return _result("SKIP", None, ["POST_COMPACT_COOLDOWN"], scores)

    if inputs.get("pinned_by_ref"):
        return _result("SKIP", None, ["PINNED_BY_REF"], scores)

    if (
        inputs["small_file_count"] < inputs["min_files_to_compact"]
        and inputs["delete_file_count"] < 3
        and inputs["manifest_file_count"] < 20
        and inputs["metadata_json_count"] < 80
    ):
        return _result("SKIP", None, ["BELOW_MIN_BLOAT_FLOOR"], scores)

    if roi >= inputs["compact_roi_threshold"]:
        strategy = select_strategy(
            S,
            D,
            M,
            H,
            inputs.get("has_multi_column_filter", False),
            inputs.get("has_single_column_filter", False),
        )
        return _result("COMPACT", strategy, ["ROI_ABOVE_THRESHOLD"], scores)

    return _result("SKIP", None, ["BELOW_ROI_THRESHOLD"], scores)
