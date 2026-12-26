import shutil


def free_volume_bytes(path="/"):
    return shutil.disk_usage(path).free


def has_headroom(estimated_rewrite_bytes, path="/", safety_multiplier=2.2):
    free_bytes = free_volume_bytes(path)
    required = safety_multiplier * estimated_rewrite_bytes
    return free_bytes >= required, free_bytes
