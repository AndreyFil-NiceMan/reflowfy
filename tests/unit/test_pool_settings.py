"""Tests for bounded manager and worker database pools."""

import pytest

from reflowfy.store.pool_settings import pool_settings


@pytest.mark.parametrize("size,overflow", [(5, 5), (2, 1)])
def test_pool_defaults(monkeypatch, size, overflow):
    monkeypatch.delenv("DB_POOL_SIZE", raising=False)
    monkeypatch.delenv("DB_MAX_OVERFLOW", raising=False)
    assert pool_settings(size, overflow) == {"pool_size": size, "max_overflow": overflow}


def test_pool_overrides(monkeypatch):
    monkeypatch.setenv("DB_POOL_SIZE", "4")
    monkeypatch.setenv("DB_MAX_OVERFLOW", "0")
    assert pool_settings(5, 5) == {"pool_size": 4, "max_overflow": 0}


@pytest.mark.parametrize("size,overflow", [("0", "1"), ("-1", "1"), ("2", "-1"), ("x", "1")])
def test_pool_rejects_unbounded_or_invalid_values(monkeypatch, size, overflow):
    monkeypatch.setenv("DB_POOL_SIZE", size)
    monkeypatch.setenv("DB_MAX_OVERFLOW", overflow)
    with pytest.raises(ValueError):
        pool_settings(5, 5)
