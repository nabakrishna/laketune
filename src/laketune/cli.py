import json
from typing import Optional

import typer

from laketune.benchmark.duckdb_harness import run_benchmark_suite
from laketune.collector import iceberg_inspector, partition_advisor
from laketune.db import fetch_one
from laketune.executor.runner import run_for_table
from laketune.ingestion import fragmenter, generator

app = typer.Typer()


@app.command()
def generate(namespace: str = "laketune_demo", table_name: str = "orders", total_rows: int = 50000):
    table = generator.create_managed_table(namespace=namespace, table_name=table_name)
    generator.seed_healthy_data(table, total_rows=total_rows)
    typer.echo(f"seeded {namespace}.{table_name} with {total_rows} rows")


@app.command()
def fragment(namespace: str = "laketune_demo", table_name: str = "orders"):
    fragmenter.storm_small_files(namespace, table_name)
    fragmenter.enable_merge_on_read(namespace, table_name)
    fragmenter.inject_deletes(namespace, table_name)
    fragmenter.evolve_schema_add_channel(namespace, table_name)
    typer.echo(f"fragmented {namespace}.{table_name}")


@app.command()
def inspect(namespace: str = "laketune_demo", table_name: str = "orders"):
    partition_rows, elapsed = iceberg_inspector.collect_partition_stats(namespace, table_name)
    partition_rows = partition_advisor.annotate(partition_rows)
    ids = iceberg_inspector.persist_partition_stats(partition_rows)
    typer.echo(f"collected {len(partition_rows)} partitions in {elapsed:.3f}s, inserted {len(ids)} rows")


@app.command()
def maintain(namespace: str = "laketune_demo", table_name: str = "orders", catalog_name: str = "polaris"):
    outcome = run_for_table(namespace, table_name, catalog_name)
    typer.echo(json.dumps(outcome, default=str, indent=2))


@app.command()
def benchmark(
    namespace: str = "laketune_demo",
    table_name: str = "orders",
    stage: str = "BEFORE",
    catalog_name: str = "polaris",
    toxiproxy: bool = False,
    snapshot_id: Optional[int] = None,
    run_id: Optional[str] = None,
):
    if run_id is None:
        managed = fetch_one(
            "SELECT table_id FROM managed_tables WHERE catalog_name=%(c)s AND namespace_name=%(n)s AND table_name=%(t)s",
            {"c": catalog_name, "n": namespace, "t": table_name},
        )
        if managed is None:
            raise typer.BadParameter(f"table {catalog_name}.{namespace}.{table_name} not found in managed_tables")
        run_row = fetch_one(
            """
            INSERT INTO maintenance_runs (table_id, engine_name, phase, status, pre_snapshot_id, finished_at)
            VALUES (%(table_id)s, 'duckdb-standalone-benchmark', 'PRECHECK', 'SUCCEEDED', %(snapshot_id)s, NOW())
            RETURNING run_id
            """,
            {"table_id": str(managed["table_id"]), "snapshot_id": snapshot_id},
        )
        run_id = str(run_row["run_id"])

    results = run_benchmark_suite(
        namespace,
        table_name,
        run_id,
        stage.upper(),
        catalog_name=catalog_name,
        use_toxiproxy=toxiproxy,
        snapshot_id=snapshot_id,
    )
    typer.echo(json.dumps({"run_id": run_id, "stage": stage.upper(), "results": results}, default=str, indent=2))


if __name__ == "__main__":
    app()
