def compute_ratio(total_bytes_rewritten, total_net_new_bytes):
    if total_net_new_bytes <= 0:
        return float("inf") if total_bytes_rewritten > 0 else 0.0
    return total_bytes_rewritten / total_net_new_bytes


def evaluate_circuit(total_bytes_rewritten, total_net_new_bytes, limit):
    ratio = compute_ratio(total_bytes_rewritten, total_net_new_bytes)
    return ratio > limit, ratio


def compute_wa_ratio_for_table(table_id, net_new_bytes_24h):
    from laketune.db import fetch_one

    row = fetch_one(
        """
        SELECT COALESCE(SUM(bytes_rewritten), 0) AS total_rewritten
        FROM maintenance_runs
        WHERE table_id = %(table_id)s
          AND started_at >= NOW() - INTERVAL '24 hours'
        """,
        {"table_id": str(table_id)},
    )
    total_rewritten = int(row["total_rewritten"])
    return compute_ratio(total_rewritten, net_new_bytes_24h)