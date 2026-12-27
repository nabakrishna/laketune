# LakeTune

LakeTune is a local, open-source control plane for safe, ROI-driven Apache Iceberg table maintenance and benchmarking.

Instead of running blind cron compaction jobs or keeping heavy JVM optimizer clusters idle, LakeTune scores partition health, decides whether compaction is worth the cost, runs Spark ephemerally, verifies data integrity, and measures before/after query latency under both local and emulated cloud TTFB (25 ms).

---

## Stack

- **Catalog & Storage:** Apache Polaris (`1.9.1`), SeaweedFS (`4.53`)
- **Control Plane & Telemetry:** Python (`3.12`), Prefect 3, PostgreSQL (`16-alpine`)
- **Maintenance Execution:** Ephemeral PySpark (`3.5.9` / Iceberg)
- **Benchmarking:** DuckDB (`2.0.1`, uncached) + Toxiproxy (`2.13.0`, 25 ms TTFB)
- **Observability:** Grafana OSS (`13.0.2`, 14 provisioned panels)

Total idle control-plane footprint: **~1.04 GiB RAM** (`worker` ~11.6 MiB).

---

## Quick Start

1. **Start the stack:**
   ```bash
   docker compose --profile latency-bench up -d
   ```

2. **Run maintenance on a table:**
   ```bash
   docker compose exec worker python -m laketune.cli maintain \
     --namespace laketune_demo \
     --table-name orders
   ```

3. **Run unit tests:**
   ```bash
   docker compose exec -T worker pytest tests/unit -v
   ```

4. **Open Grafana:**
   - URL: `http://localhost:3000/d/laketune-overview/laketune-overview`
   - Credentials: `GRAFANA_ADMIN_USER` / `GRAFANA_ADMIN_PASSWORD` from `.env`

---

## Verified Benchmark Results (`laketune_demo.orders`, 41,002 rows)

Compaction reduced data files from **559 → 4**. Timings below are uncached P50 latency from `v_benchmark_deltas`:

| Query | Source | Before (ms) | After (ms) | Improvement % | Files (Before → After) |
| :--- | :--- | ---: | ---: | ---: | :--- |
| `full_table_aggregate` | `EMULATED_TTFB_LOCAL` (25 ms) | 2025.419 | 94.196 | **+95.35%** | 559 → 4 |
| `partition_day_range_agg` | `EMULATED_TTFB_LOCAL` (25 ms) | 2048.330 | 156.701 | **+92.35%** | 559 → 4 |
| `partition_point_lookup` | `EMULATED_TTFB_LOCAL` (25 ms) | 816.805 | 123.351 | **+84.90%** | 211 → 1 |
| `cross_partition_filter` | `EMULATED_TTFB_LOCAL` (25 ms) | 95.714 | 154.596 | **-61.52%** | 4 → 4 |
| `full_table_aggregate` | `MEASURED_LOCAL_DUCKDB` | 189.115 | 14.505 | **+92.33%** | 559 → 4 |
| `partition_day_range_agg` | `MEASURED_LOCAL_DUCKDB` | 193.475 | 18.170 | **+90.61%** | 559 → 4 |
| `partition_point_lookup` | `MEASURED_LOCAL_DUCKDB` | 86.357 | 17.030 | **+80.28%** | 211 → 1 |
| `cross_partition_filter` | `MEASURED_LOCAL_DUCKDB` | 18.294 | 16.872 | **+7.77%** | 4 → 4 |

> Cost numbers in Postgres/Grafana use `modeled_v1` assumptions and do not represent live cloud billing.

---

## Safety & Decisioning

- **Explainable ROI gating:** Logs `action` (`COMPACT`, `SKIP`, `WAIT`), strategy, score components, and `reason_codes` to `optimization_decisions`.
- **Write-amplification circuit breaker:** Stops compaction when rewrite ratio exceeds configured limit (`3.00`).
- **Integrity gate:** Pre/post row count and checksum checks stored in `integrity_audits` before destructive cleanup.
- **Guards & cooldowns:** Storage-prefix authority check, writer cooldown (`300s`), post-compact cooldown (`3600s`), orphan grace window (`72h`), and max orphan delete ratio (`15%`).

---

## Status & Known Limitations

- **Done:** Phases 1–7 (infra, ingestion, ROI engine, Spark compaction, DuckDB + Toxiproxy benchmarks, Grafana provisioning, 38/38 unit tests).
- **Pending:**
  - Five end-to-end failure-injection tests under `tests/chaos/`.
  - Local security hardening (`127.0.0.1` port bindings, read-only Grafana Postgres role, secret rotation).
  - Historical `maintenance_runs` rows have `NULL` for `post_snapshot_id` and `write_amplification_ratio` until the next live compaction run.

<br/>

---

<p align="center">
Copyright © 2026 Naba Krishna Hazarika. All rights reserved.
See <a href="LICENSE">LICENSE</a>.
</p>
