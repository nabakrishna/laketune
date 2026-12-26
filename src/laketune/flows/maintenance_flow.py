from prefect import flow, task

from laketune.executor.runner import run_for_table


@task
def run_maintenance_task(namespace, table_name, catalog_name):
    return run_for_table(namespace, table_name, catalog_name)


@flow(name="laketune-maintenance")
def maintenance_flow(namespace="laketune_demo", table_name="orders", catalog_name="polaris"):
    result = run_maintenance_task(namespace, table_name, catalog_name)
    if result.get("executed") and result.get("status") != "SUCCEEDED":
        raise RuntimeError(f"spark maintenance run failed: {result.get('spark_stderr_tail')}")
    return result


if __name__ == "__main__":
    maintenance_flow()
