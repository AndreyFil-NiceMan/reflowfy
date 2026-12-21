"""The long benchmark needs a timeout above its scheduled duration."""

from unittest.mock import Mock

import pytest

from scripts import bench_record_rate as bench


def test_slow_profile_checks_sink_receipts_and_counts_refills(monkeypatch):
    instance = Mock()
    instance.run.return_value = "e"
    instance.wait.return_value = {"state": "completed"}
    instance.jobs.return_value = [{"stats": {"record_rate_parks": 99, "record_rate_refills": 2}}]
    instance.arrivals.return_value = [(12 * i, 1, [i + 1]) for i in range(100)]
    monkeypatch.setattr(bench, "SINK_INTERNAL", "http://worker-sink")
    result = bench.run_scenario(instance, bench.PROFILES["slow"][0], 0.8, scheduler=True)
    assert instance.run.call_args.args[0] == "dist_record_rate"
    assert instance.run.call_args.args[1]["sink_url"] == "http://worker-sink"
    assert instance.wait.call_args.kwargs["timeout"] > 1188
    assert result["ok"] and result["records"] == 100
    assert result["seconds"] == 1188 and result["p95_gap_seconds"] == 12
    assert result["record_rate_parks"] == 99 and result["record_rate_refills"] == 2
    assert instance.reset.call_count == 2


@pytest.mark.parametrize("ids", [[1, 2, 2], [1, 2], [1, 2, 4]])
def test_incorrect_receipts_fail_even_when_the_count_matches(ids):
    result = bench.report(
        bench.Scenario("loss", 60, 3),
        [(i, 1, [v]) for i, v in enumerate(ids)],
        {"state": "completed"},
        [1, 2, 3],
        60,
        0,
    )
    assert not result["ok"] and result["missing"] == 1
