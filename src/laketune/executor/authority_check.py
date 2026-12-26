from urllib.parse import urlparse


def _authority(uri):
    parsed = urlparse(uri)
    return f"{parsed.scheme}://{parsed.netloc}"


def check_authority(file_uris, expected_storage_prefix):
    expected_parsed = urlparse(expected_storage_prefix)
    expected_authority = _authority(expected_storage_prefix)
    expected_path_prefix = expected_parsed.path.rstrip("/") + "/"

    if not file_uris:
        return True, []

    mismatched = []
    for uri in file_uris:
        parsed = urlparse(uri)
        actual_authority = f"{parsed.scheme}://{parsed.netloc}"
        has_traversal = ".." in parsed.path.split("/")
        if (
            actual_authority != expected_authority
            or has_traversal
            or not parsed.path.startswith(expected_path_prefix)
        ):
            mismatched.append(uri)

    passed = len(mismatched) == 0
    return passed, mismatched
