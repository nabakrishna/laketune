import statistics

SKEW_MULTIPLE = 4.0
OVER_PARTITION_MIN_PARTITIONS = 10
OVER_PARTITION_TINY_FILE_RATIO = 0.6
TINY_PARTITION_FILE_COUNT = 3


def annotate(partition_rows):
    if not partition_rows:
        return partition_rows

    sizes = [r["total_data_bytes"] for r in partition_rows]
    median_size = statistics.median(sizes) if sizes else 0

    tiny_partitions = sum(
        1 for r in partition_rows if r["data_file_count"] <= TINY_PARTITION_FILE_COUNT
    )
    over_partitioned = (
        len(partition_rows) >= OVER_PARTITION_MIN_PARTITIONS
        and (tiny_partitions / len(partition_rows)) >= OVER_PARTITION_TINY_FILE_RATIO
    )

    for row in partition_rows:
        flags = []
        if median_size > 0 and row["total_data_bytes"] > SKEW_MULTIPLE * median_size:
            flags.append("SKEWED_PARTITION_HOT")
        if median_size > 0 and row["total_data_bytes"] < median_size / SKEW_MULTIPLE and row["data_file_count"] > 0:
            flags.append("SKEWED_PARTITION_COLD")
        if over_partitioned:
            flags.append("OVER_PARTITIONED_TABLE")
        if row["small_file_count"] > 0 and row["data_file_count"] > 0 and row["small_file_count"] == row["data_file_count"]:
            flags.append("ALL_FILES_SMALL")
        row["advisor_flags_json"] = flags

    return partition_rows
