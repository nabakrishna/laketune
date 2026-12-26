import os
import sys
from datetime import datetime, timedelta, timezone
from urllib.parse import urlparse

import psycopg
from pyspark.sql import SparkSession


def env(key, default=None, required=False):
    value = os.environ.get(key, default)
    if required and not value:
        raise RuntimeError(f"missing required env var {key}")
    return value


def pg_connect():
    return psycopg.connect(
        host=env("POSTGRES_HOST", "postgres"),
        port=env("POSTGRES_PORT", "5432"),
        user=env("POSTGRES_USER", required=True),
        password=env("POSTGRES_PASSWORD", required=True),
        dbname=env("POSTGRES_DB", "laketune_telemetry"),
        autocommit=True,
    )


def insert_run(conn, table_id, phase, status, **fields):
    columns = ["table_id", "engine_name", "phase", "status"] + list(fields.keys())
    values = [table_id, "spark", phase, status] + list(fields.values())
    placeholders = ", ".join(["%s"] * len(values))
    column_list = ", ".join(columns)
    with conn.cursor() as cur:
        cur.execute(
            f"INSERT INTO maintenance_runs ({column_list}) VALUES ({placeholders}) RETURNING run_id",
            values,
        )
        return cur.fetchone()[0]


def update_run(conn, run_id, **fields):
    set_clause = ", ".join(f"{k} = %s" for k in fields.keys())
    with conn.cursor() as cur:
        cur.execute(
            f"UPDATE maintenance_runs SET {set_clause} WHERE run_id = %s",
            list(fields.values()) + [run_id],
        )


def _normalize_prefix(path):
    return path if path.endswith("/") else path + "/"


def check_authority(file_uris, expected_storage_prefix):
    expected = urlparse(expected_storage_prefix)
    expected_authority = f"{expected.scheme}://{expected.netloc}"
    expected_path = _normalize_prefix(expected.path)
    if not file_uris:
        return True, []
    mismatched = []
    for uri in file_uris:
        parsed = urlparse(uri)
        actual_authority = f"{parsed.scheme}://{parsed.netloc}"
        has_traversal = ".." in parsed.path.split("/")
        if actual_authority != expected_authority or has_traversal or not parsed.path.startswith(expected_path):
            mismatched.append(uri)
    return len(mismatched) == 0, mismatched


def build_spark_session(
    catalog_name,
    polaris_uri,
    client_id,
    client_secret,
    realm,
    s3_endpoint,
    s3_access_key,
    s3_secret_key,
    client_region,
):
    builder = (
        SparkSession.builder.appName("laketune-maintenance")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.session.timeZone", "UTC")
        .config(f"spark.sql.catalog.{catalog_name}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{catalog_name}.type", "rest")
        .config(f"spark.sql.catalog.{catalog_name}.uri", polaris_uri)
        .config(f"spark.sql.catalog.{catalog_name}.credential", f"{client_id}:{client_secret}")
        .config(f"spark.sql.catalog.{catalog_name}.scope", "PRINCIPAL_ROLE:ALL")
        .config(f"spark.sql.catalog.{catalog_name}.header.Polaris-Realm", realm)
        .config(f"spark.sql.catalog.{catalog_name}.header.X-Iceberg-Access-Delegation", "")
        .config(f"spark.sql.catalog.{catalog_name}.warehouse", catalog_name)
        .config(f"spark.sql.catalog.{catalog_name}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config(f"spark.sql.catalog.{catalog_name}.s3.endpoint", s3_endpoint)
        .config(f"spark.sql.catalog.{catalog_name}.s3.path-style-access", "true")
        .config(f"spark.sql.catalog.{catalog_name}.s3.access-key-id", s3_access_key)
        .config(f"spark.sql.catalog.{catalog_name}.s3.secret-access-key", s3_secret_key)
        .config(f"spark.sql.catalog.{catalog_name}.client.region", client_region)
    )
    return builder.getOrCreate()


def main():
    table_id = env("LAKETUNE_TABLE_ID", required=True)
    catalog_name = env("LAKETUNE_CATALOG_NAME", "laketune_catalog")
    namespace = env("LAKETUNE_NAMESPACE", required=True)
    table_name = env("LAKETUNE_TABLE_NAME", required=True)
    pre_snapshot_id = int(env("LAKETUNE_PRE_SNAPSHOT_ID", required=True))
    snapshot_retention_hours = int(env("LAKETUNE_SNAPSHOT_RETENTION_HOURS", "24"))
    retain_last_snapshots = int(env("LAKETUNE_RETAIN_LAST_SNAPSHOTS", "5"))
    orphan_grace_hours = int(env("LAKETUNE_ORPHAN_GRACE_HOURS", "72"))
    max_orphan_delete_ratio = float(env("LAKETUNE_MAX_ORPHAN_DELETE_RATIO", "0.15"))
    expected_storage_prefix = env("LAKETUNE_EXPECTED_STORAGE_PREFIX", required=True)

    full_table = f"{catalog_name}.{namespace}.{table_name}"
    conn = pg_connect()
    spark = build_spark_session(
        catalog_name,
        env("POLARIS_CATALOG_URI", "http://polaris:8181/api/catalog"),
        env("POLARIS_CLIENT_ID", required=True),
        env("POLARIS_CLIENT_SECRET", required=True),
        env("POLARIS_REALM", "default-realm"),
        env("SEAWEEDFS_S3_ENDPOINT", "http://seaweedfs:8333"),
        env("SEAWEEDFS_ACCESS_KEY", required=True),
        env("SEAWEEDFS_SECRET_KEY", required=True),
        env("AWS_REGION", "us-east-1"),
    )

    overall_status = "SUCCEEDED"
    overall_error_class = None
    overall_error_message = None
    exit_code = 0
    current_run_id = None
    post_snapshot_id = None

    try:
        current_run_id = insert_run(conn, table_id, "REWRITE_DATA", "RUNNING", pre_snapshot_id=pre_snapshot_id)
        rewrite_result = spark.sql(
            f"""
            CALL {catalog_name}.system.rewrite_data_files(
              table => '{namespace}.{table_name}',
              options => map(
                'delete-file-threshold','3',
                'remove-dangling-deletes','true',
                'partial-progress.enabled','true',
                'partial-progress.max-commits','10',
                'max-file-group-size-bytes','1073741824',
                'max-concurrent-file-group-rewrites','1',
                'rewrite-job-order','bytes-asc'
              )
            )
            """
        ).collect()
        rewritten_bytes = (
            sum(int(r["rewritten_bytes_count"] or 0) for r in rewrite_result)
            if rewrite_result
            else 0
        )
        update_run(
            conn,
            current_run_id,
            status="SUCCEEDED",
            bytes_rewritten=rewritten_bytes,
            finished_at=datetime.now(timezone.utc),
        )
        current_run_id = None

        current_run_id = insert_run(conn, table_id, "REWRITE_MANIFESTS", "RUNNING")
        spark.sql(f"CALL {catalog_name}.system.rewrite_manifests(table => '{namespace}.{table_name}')").collect()
        update_run(conn, current_run_id, status="SUCCEEDED", finished_at=datetime.now(timezone.utc))
        manifests_run_id = current_run_id
        current_run_id = None

        pre_df = spark.read.format("iceberg").option("snapshot-id", pre_snapshot_id).load(full_table)
        pre_count = pre_df.count()
        pre_checksum = str(pre_df.selectExpr("sum(hash(*)) as checksum").collect()[0]["checksum"])

        post_snapshot_id = spark.sql(
            f"SELECT snapshot_id FROM {full_table}.snapshots ORDER BY committed_at DESC LIMIT 1"
        ).collect()[0]["snapshot_id"]
        post_df = spark.table(full_table)
        post_count = post_df.count()
        post_checksum = str(post_df.selectExpr("sum(hash(*)) as checksum").collect()[0]["checksum"])

        update_run(conn, manifests_run_id, post_snapshot_id=post_snapshot_id)

        audit_status = "PASSED" if pre_count == post_count and pre_checksum == post_checksum else "FAILED"
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO integrity_audits (
                    run_id, table_id, pre_snapshot_id, post_snapshot_id,
                    pre_row_count, post_row_count, pre_checksum, post_checksum, status
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                """,
                [
                    manifests_run_id,
                    table_id,
                    pre_snapshot_id,
                    post_snapshot_id,
                    pre_count,
                    post_count,
                    pre_checksum,
                    post_checksum,
                    audit_status,
                ],
            )

        if audit_status == "FAILED":
            raise RuntimeError(
                f"integrity audit failed: pre_count={pre_count} post_count={post_count} "
                f"pre_checksum={pre_checksum} post_checksum={post_checksum}"
            )

        current_run_id = insert_run(conn, table_id, "EXPIRE_SNAPSHOTS", "RUNNING")
        older_than = datetime.now(timezone.utc) - timedelta(hours=snapshot_retention_hours)
        spark.sql(
            f"""
            CALL {catalog_name}.system.expire_snapshots(
              table => '{namespace}.{table_name}',
              older_than => TIMESTAMP '{older_than.strftime('%Y-%m-%d %H:%M:%S')}',
              retain_last => {retain_last_snapshots}
            )
            """
        ).collect()
        update_run(conn, current_run_id, status="SUCCEEDED", finished_at=datetime.now(timezone.utc))
        current_run_id = None

        current_run_id = insert_run(conn, table_id, "REMOVE_ORPHANS", "RUNNING")
        orphan_older_than = datetime.now(timezone.utc) - timedelta(hours=orphan_grace_hours)
        dry_run_result = spark.sql(
            f"""
            CALL {catalog_name}.system.remove_orphan_files(
              table => '{namespace}.{table_name}',
              older_than => TIMESTAMP '{orphan_older_than.strftime('%Y-%m-%d %H:%M:%S')}',
              dry_run => true,
              prefix_listing => true
            )
            """
        ).collect()
        candidate_paths = [r["orphan_file_location"] for r in dry_run_result]
        live_file_count = spark.sql(f"SELECT count(*) as c FROM {full_table}.files").collect()[0]["c"]

        authority_ok, mismatched = check_authority(candidate_paths, expected_storage_prefix)
        orphan_ratio = len(candidate_paths) / max(live_file_count, 1)

        if not authority_ok:
            update_run(
                conn,
                current_run_id,
                status="ABORTED",
                error_class="AuthorityMismatch",
                error_message=f"mismatched URIs: {mismatched[:5]}",
                finished_at=datetime.now(timezone.utc),
            )
        elif orphan_ratio > max_orphan_delete_ratio:
            update_run(
                conn,
                current_run_id,
                status="ABORTED",
                error_class="OrphanRatioExceeded",
                error_message=f"ratio={orphan_ratio:.4f} limit={max_orphan_delete_ratio}",
                finished_at=datetime.now(timezone.utc),
            )
        elif len(candidate_paths) == 0:
            update_run(
                conn,
                current_run_id,
                status="SUCCEEDED",
                orphan_files_candidate=0,
                orphan_files_removed=0,
                finished_at=datetime.now(timezone.utc),
            )
        else:
            spark.sql(
                f"""
                CALL {catalog_name}.system.remove_orphan_files(
                  table => '{namespace}.{table_name}',
                  older_than => TIMESTAMP '{orphan_older_than.strftime('%Y-%m-%d %H:%M:%S')}',
                  dry_run => false,
                  prefix_listing => true
                )
                """
            ).collect()
            update_run(
                conn,
                current_run_id,
                status="SUCCEEDED",
                orphan_files_candidate=len(candidate_paths),
                orphan_files_removed=len(candidate_paths),
                finished_at=datetime.now(timezone.utc),
            )
        current_run_id = None

    except Exception as exc:
        overall_status = "FAILED"
        overall_error_class = type(exc).__name__
        overall_error_message = str(exc)[:4000]
        exit_code = 1
        print(f"LAKETUNE_MAINTENANCE_ERROR: {exc}", file=sys.stderr)
        if current_run_id is not None:
            update_run(
                conn,
                current_run_id,
                status="FAILED",
                error_class=overall_error_class,
                error_message=overall_error_message,
                finished_at=datetime.now(timezone.utc),
            )

    finally:
        insert_run(
            conn,
            table_id,
            "FULL_PIPELINE",
            overall_status,
            pre_snapshot_id=pre_snapshot_id,
            post_snapshot_id=post_snapshot_id,
            error_class=overall_error_class,
            error_message=overall_error_message,
            finished_at=datetime.now(timezone.utc),
        )
        conn.close()
        spark.stop()

    sys.exit(exit_code)


if __name__ == "__main__":
    main()
