from laketune.db import execute, fetch_one

DEFAULT_MODEL_VERSION = "modeled_v1"


def ensure_default_cost_model():
    existing = fetch_one("SELECT model_version FROM cost_model_assumptions WHERE is_active = TRUE")
    if existing:
        return existing["model_version"]
    execute(
        """
        INSERT INTO cost_model_assumptions (
            model_version, provider_label, region_label,
            storage_usd_per_gb_month, list_usd_per_1000, get_usd_per_1000,
            put_usd_per_1000, head_usd_per_1000, compute_usd_per_gb_rewritten,
            simulated_ttfb_ms_per_get, effective_from, is_active
        ) VALUES (
            %(model_version)s, 'modeled-generic-s3', 'local-sim',
            0.023, 0.005, 0.0004, 0.005, 0.0004, 0.01,
            25.00, CURRENT_DATE, TRUE
        )
        """,
        {"model_version": DEFAULT_MODEL_VERSION},
    )
    return DEFAULT_MODEL_VERSION


def get_active_cost_model():
    return fetch_one("SELECT * FROM cost_model_assumptions WHERE is_active = TRUE")


def estimate_rewrite_cost_usd(estimated_rewrite_bytes, model):
    gb = estimated_rewrite_bytes / (1024 ** 3)
    return round(gb * float(model["compute_usd_per_gb_rewritten"]), 6)


def estimate_monthly_storage_savings_usd(bytes_reclaimed, model):
    gb = bytes_reclaimed / (1024 ** 3)
    return round(gb * float(model["storage_usd_per_gb_month"]), 6)


def estimate_query_api_cost_usd(list_calls, get_calls, head_calls, model):
    list_cost = (list_calls / 1000.0) * float(model["list_usd_per_1000"])
    get_cost = (get_calls / 1000.0) * float(model["get_usd_per_1000"])
    head_cost = (head_calls / 1000.0) * float(model["head_usd_per_1000"])
    return round(list_cost + get_cost + head_cost, 6)


def estimate_ttfb_penalty_ms(get_calls, head_calls, model):
    return round((get_calls + head_calls) * float(model["simulated_ttfb_ms_per_get"]), 2)
