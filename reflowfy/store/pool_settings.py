"""Bounded SQLAlchemy connection pools, configured per process."""

import os


def pool_settings(default_size: int, default_overflow: int) -> dict[str, int]:
    """Read pool limits. Zero-sized SQLAlchemy pools and negative overflow are unbounded."""
    size = int(os.getenv("DB_POOL_SIZE", str(default_size)))
    overflow = int(os.getenv("DB_MAX_OVERFLOW", str(default_overflow)))
    if size < 1 or overflow < 0:
        raise ValueError("DB_POOL_SIZE must be positive and DB_MAX_OVERFLOW must be nonnegative")
    return {"pool_size": size, "max_overflow": overflow}
