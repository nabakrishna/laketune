from laketune.executor.authority_check import check_authority


def test_authority_passes_for_matching_prefix():
    ok, mismatched = check_authority(
        ["s3://laketune-warehouse/orders/data/x.parquet"],
        "s3://laketune-warehouse/orders/",
    )
    assert ok is True
    assert mismatched == []


def test_authority_blocks_sibling_prefix_collision():
    ok, mismatched = check_authority(
        ["s3://laketune-warehouse/orders_backup/x.parquet"],
        "s3://laketune-warehouse/orders/",
    )
    assert ok is False
    assert mismatched


def test_authority_blocks_path_traversal():
    ok, mismatched = check_authority(
        ["s3://laketune-warehouse/orders/../other/x.parquet"],
        "s3://laketune-warehouse/orders/",
    )
    assert ok is False
    assert mismatched


def test_authority_blocks_wrong_bucket():
    ok, mismatched = check_authority(
        ["s3://other-bucket/orders/x.parquet"],
        "s3://laketune-warehouse/orders/",
    )
    assert ok is False
    assert mismatched


def test_authority_ignores_dotted_filenames():
    ok, mismatched = check_authority(
        ["s3://laketune-warehouse/orders/part..0.parquet"],
        "s3://laketune-warehouse/orders/",
    )
    assert ok is True
    assert mismatched == []


def test_authority_empty_file_list_passes_trivially():
    ok, mismatched = check_authority([], "s3://laketune-warehouse/orders/")
    assert ok is True
    assert mismatched == []
