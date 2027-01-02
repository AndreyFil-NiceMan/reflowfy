"""Distributed E2E: destination paths over Kafka and real workers.

Per-record API params and headers, raw and empty bodies, 4xx, unreachable and unhealthy
hosts, configurations ``api_destination`` refuses, Retry-After (honoured by the
destination or by ``job_retry``), ``@destination(per_record=True)`` routing outcomes and
content dedup with a partly new job or a narrowed multicast.

Pipelines: ``pipelines/dist_cov_c_pipelines.py``.
"""

import datetime
import email.utils
import time
from typing import Any, Callable, Dict, List

import pytest

from .helpers import Manager, Sink, assert_exactly_once, job_states, wait_until_nothing_in_flight

Params = Callable[..., Dict[str, Any]]


def ids(n: int) -> List[int]:
    return list(range(1, n + 1))


def _errors(manager: Manager, execution: str) -> List[str]:
    return [str(j.get("error_message") or "") for j in manager.jobs(execution)]


def _job_stats(manager: Manager, execution: str) -> List[Dict[str, Any]]:
    return [dict(j.get("stats") or {}) for j in manager.jobs(execution)]


def _rules(sink: Sink, channel: str) -> Dict[str, Any]:
    response = sink.http.post(f"/config/{channel}", json={})
    response.raise_for_status()
    return dict(response.json()["rules"])


# --------------------------------------------------------------------------------
# api_destination
# --------------------------------------------------------------------------------


class TestApiPerRecord:
    def test_params_from_templates_and_a_record_field_and_header_templates(
        self, manager: Manager, sink: Sink, channel: str, params: Params
    ):
        execution = manager.run(
            "dist_cov_c_api", params(total=6, per_job=6, scenario="params_and_headers")
        )

        assert manager.wait(execution)["state"] == "completed"
        assert_exactly_once(sink, channel, ids(6))
        for record_id, batch in zip(sink.ids(channel), sink.batches(channel)):
            region = "eu" if record_id % 2 else "us"
            query, headers = batch["meta"]["query"], batch["meta"]["headers"]
            assert query["region"] == [region]
            assert query["tags"] == [f"t{record_id}", "all"]  # a list repeats the param
            assert query["fixed"] == ["f"]
            if record_id % 3 == 0:  # the record's own query: removes "drop", adds "extra"
                assert "drop" not in query and query["extra"] == [str(record_id)]
            else:
                assert query["drop"] == ["d"] and "extra" not in query
            assert headers["x-cov-region"] == region
            assert headers["x-cov-static"] == "s"

    def test_a_headers_function_per_record(
        self, manager: Manager, sink: Sink, channel: str, params: Params
    ):
        execution = manager.run("dist_cov_c_api", params(total=6, per_job=3, scenario="headers_fn"))

        assert manager.wait(execution)["state"] == "completed"
        assert_exactly_once(sink, channel, ids(6))
        for record_id, batch in zip(sink.ids(channel), sink.batches(channel)):
            parity = batch["meta"]["headers"].get("x-cov-parity")
            assert parity == (None if record_id % 2 else "even")

    @pytest.mark.parametrize(
        "scenario, message",
        [
            ("params_field_not_dict", "params_field 'query' on record 1 of 5 must be a dict"),
            ("param_missing", "placeholder {nope} has no matching field on record 1 of 5"),
            ("headers_fn_raises", "headers function failed on record 1 of 5: LookupError"),
            ("headers_fn_not_mapping", "headers function returned list for record 1 of 5"),
            ("headers_fn_bad_value", "headers on record 1 of 5 must map str to str"),
            ("fn_without_per_record", "headers= is a function of the record, but"),
            ("body_and_body_field", "pass body= or body_field=, not both"),
            ("body_field_without_per_record", "body_field= names a field of the record, but"),
            ("params_field_without_per_record", "params_field= names a field of the record, but"),
            ("same_fields", "params_field= and body_field= must differ"),
            ("unreachable", "Request failed"),
            ("unhealthy", "Destination health check failed"),
        ],
    )
    def test_a_request_that_cannot_be_built_or_sent_fails_the_job(
        self,
        manager: Manager,
        sink: Sink,
        channel: str,
        params: Params,
        scenario: str,
        message: str,
    ):
        execution = manager.run("dist_cov_c_api", params(total=10, per_job=5, scenario=scenario))

        stats = manager.wait(execution)
        assert (stats["state"], stats["jobs_failed"]) == ("failed", 2), stats
        errors = _errors(manager, execution)
        assert all(message in e for e in errors), errors
        assert sink.ids(channel) == []


class TestApiBodies:
    def test_a_4xx_is_not_retried(self, manager: Manager, sink: Sink, channel: str, params: Params):
        sink.rules(channel, fail_next=100, fail_status=404)
        execution = manager.run("dist_cov_c_api", params(total=10, per_job=5, scenario="permanent"))

        stats = manager.wait(execution)
        assert (stats["state"], stats["jobs_failed"]) == ("failed", 2), stats
        assert all("not retried" in e for e in _errors(manager, execution))
        # One request per job, though the destination would retry a 5xx.
        assert _rules(sink, channel)["fail_next"] == 98

    @pytest.mark.parametrize("scenario", ["raw_body", "no_body"])
    def test_a_text_body_and_no_body_are_sent(
        self, manager: Manager, sink: Sink, channel: str, params: Params, scenario: str
    ):
        execution = manager.run("dist_cov_c_api", params(total=10, per_job=5, scenario=scenario))

        assert manager.wait(execution)["state"] == "completed"
        # Neither body carries a records list: the sink stores two empty deliveries.
        assert [b["size"] for b in sink.batches(channel)] == [0, 0]


class TestRetryAfter:
    @pytest.mark.parametrize("header", ["seconds", "http-date"])
    def test_the_destination_waits_what_retry_after_says(
        self, manager: Manager, sink: Sink, channel: str, params: Params, header: str
    ):
        value = "2" if header == "seconds" else email.utils.formatdate(time.time() + 3, usegmt=True)
        sink.rules(channel, fail_next=1, fail_status=503, retry_after=value)
        started = time.time()
        execution = manager.run(
            "dist_cov_c_api_retry", params(total=5, per_job=5, scenario="destination")
        )

        assert manager.wait(execution, poll=0.2)["state"] == "completed"
        # The destination's own backoff is 0.1 s; only the header explains the wait.
        assert time.time() - started >= 1.5
        assert_exactly_once(sink, channel, ids(5))
        assert not _job_stats(manager, execution)[0].get("retry_count")

    def test_an_unreadable_retry_after_falls_back_to_the_backoff(
        self, manager: Manager, sink: Sink, channel: str, params: Params
    ):
        sink.rules(channel, fail_next=1, fail_status=503, retry_after="soon")
        execution = manager.run(
            "dist_cov_c_api_retry", params(total=5, per_job=5, scenario="destination")
        )

        assert manager.wait(execution)["state"] == "completed"
        assert_exactly_once(sink, channel, ids(5))

    def test_job_retry_waits_what_retry_after_says(
        self, manager: Manager, sink: Sink, channel: str, params: Params
    ):
        sink.rules(channel, fail_next=1, fail_status=503, retry_after="2")
        execution = manager.run("dist_cov_c_api_retry", params(total=5, per_job=5, scenario="job"))

        assert manager.wait(execution)["state"] == "completed"
        assert_exactly_once(sink, channel, ids(5))
        stats = _job_stats(manager, execution)[0]
        assert stats["retry_count"] == 1
        assert [e["type"] for e in stats["error_history"]] == ["DestinationError"]
        # When it failed, by the database's clock (naive UTC, like completed_at).
        (entry,) = stats["error_history"]
        failed_at = datetime.datetime.fromisoformat(entry["at"])
        assert abs(
            datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None) - failed_at
        ) < datetime.timedelta(minutes=10)

    def test_a_nested_exception_class_is_retried_and_its_long_message_shortened(
        self, manager: Manager, sink: Sink, channel: str, params: Params
    ):
        execution = manager.run(
            "dist_cov_c_api_retry", params(total=5, per_job=5, scenario="flaky")
        )

        assert manager.wait(execution)["state"] == "completed"
        assert_exactly_once(sink, channel, ids(5))
        stats = _job_stats(manager, execution)[0]
        assert stats["retry_count"] == 1
        (error,) = stats["error_history"]
        # The step's TransformationError wraps it; the history names what was raised.
        assert error["type"] == "Flaky"
        assert "first attempt fails" in error["message"]
        assert len(error["message"]) <= 200


class TestRetryAfterCancel:
    def test_a_job_failing_after_its_execution_was_cancelled_is_not_retried(
        self, manager: Manager, channel: str, params: Params
    ):
        execution = manager.run("dist_cov_c_retry_cancel", params(total=1, per_job=1, slow_s=4.0))
        deadline = time.time() + 60
        while job_states(manager, execution).get("running") != 1:
            assert time.time() < deadline, job_states(manager, execution)
            time.sleep(0.2)

        response = manager.post(f"/executions/{execution}/cancel")
        assert response.status_code == 200, response.text
        states = wait_until_nothing_in_flight(manager, execution)

        assert states == {"failed": 1}, states
        (job,) = manager.jobs(execution)
        assert not job["stats"].get("retry_scheduled")
        assert "upstream went away" in (job["error_message"] or "")
        assert manager.stats(execution)["state"] == "cancelled"


# --------------------------------------------------------------------------------
# @destination(per_record=True)
# --------------------------------------------------------------------------------


class TestRouting:
    def test_skips_by_reason_and_by_error_and_a_body_per_record(
        self, manager: Manager, sink: Sink, channel: str, params: Params
    ):
        execution = manager.run("dist_cov_c_route", params(total=20, per_job=20, scenario="route"))

        assert manager.wait(execution)["state"] == "completed"
        skipped = {5, 10, 15, 20, 7, 14}
        assert_exactly_once(sink, channel, [i for i in ids(20) if i not in skipped])
        (stats,) = _job_stats(manager, execution)
        assert stats["record_skip_reasons"] == {"multiple of five": 4, "KeyError": 2}
        assert stats["destinations"] == 1  # the records differ in the body alone

    def test_every_record_skipped_sends_nothing(
        self, manager: Manager, sink: Sink, channel: str, params: Params
    ):
        execution = manager.run(
            "dist_cov_c_route", params(total=5, per_job=5, scenario="all_skipped")
        )

        assert manager.wait(execution)["state"] == "completed"
        assert sink.ids(channel) == []
        assert _job_stats(manager, execution)[0]["record_skip_reasons"] == {"nothing wanted": 5}

    def test_an_async_router_skips_timeouts_and_errors(
        self, manager: Manager, sink: Sink, channel: str, params: Params
    ):
        execution = manager.run("dist_cov_c_route", params(total=8, per_job=8, scenario="async"))

        assert manager.wait(execution)["state"] == "completed"
        assert_exactly_once(sink, channel, [2, 3, 5, 6, 7])
        reasons = _job_stats(manager, execution)[0]["record_skip_reasons"]
        assert reasons == {"RuntimeError": 1, "TimeoutError": 2}

    def test_a_fan_out_returned_for_a_record(
        self, manager: Manager, sink: Sink, channel: str, params: Params
    ):
        execution = manager.run(
            "dist_cov_c_route", params(total=10, per_job=5, scenario="returns_fan_out")
        )
        try:
            assert manager.wait(execution)["state"] == "completed"
            assert_exactly_once(sink, channel, ids(10))
            assert_exactly_once(sink, f"{channel}-copy", ids(10))
        finally:
            sink.reset(f"{channel}-copy")

    def test_an_unhealthy_optional_destination_does_not_fail_the_job(
        self, manager: Manager, sink: Sink, channel: str, params: Params
    ):
        execution = manager.run(
            "dist_cov_c_route", params(total=10, per_job=5, scenario="optional_unhealthy")
        )

        assert manager.wait(execution)["state"] == "completed"
        assert_exactly_once(sink, channel, ids(10))
        assert all(s.get("destinations_failed_optional") for s in _job_stats(manager, execution))

    @pytest.mark.parametrize(
        "scenario, message, failed",
        [
            ("fails", "failed on record 2 of 5: KeyError", 1),
            ("bad_return", "returned str for record 1 of 5", 2),
            ("returns_router", "which chooses destinations per record itself", 2),
        ],
    )
    def test_a_router_that_raises_or_returns_no_destination_fails_the_job(
        self,
        manager: Manager,
        sink: Sink,
        channel: str,
        params: Params,
        scenario: str,
        message: str,
        failed: int,
    ):
        execution = manager.run("dist_cov_c_route", params(total=10, per_job=5, scenario=scenario))

        stats = manager.wait(execution)
        assert stats["jobs_failed"] == failed, stats
        assert sum(message in e for e in _errors(manager, execution)) == failed
        # The other job of "fails" (ids 6..10) routes every record.
        assert_exactly_once(sink, channel, list(range(6, 11)) if failed == 1 else [])


# --------------------------------------------------------------------------------
# Content dedup
# --------------------------------------------------------------------------------


class TestDedup:
    def test_a_partly_new_job_sends_only_its_new_records(
        self, manager: Manager, sink: Sink, channel: str, params: Params
    ):
        first = manager.run("dist_cov_c_dedup", params(total=10, per_job=10))
        assert manager.wait(first)["state"] == "completed"

        second = manager.run("dist_cov_c_dedup", params(total=15, per_job=15))

        assert manager.wait(second)["state"] == "completed"
        # The destination was built again for the 5 new records: its body holds only them.
        assert_exactly_once(sink, channel, ids(15))
        assert [b["size"] for b in sink.batches(channel)] == [10, 5]
        assert _job_stats(manager, second)[0]["records_deduplicated"] == 10

    def test_a_multicast_record_goes_only_where_it_is_new(
        self, manager: Manager, sink: Sink, channel: str, params: Params
    ):
        first = manager.run("dist_cov_c_dedup", params(total=6, per_job=6, scenario="multi_a"))
        assert manager.wait(first)["state"] == "completed"

        second = manager.run("dist_cov_c_dedup", params(total=6, per_job=6, scenario="multi_ab"))
        try:
            assert manager.wait(second)["state"] == "completed"
            assert_exactly_once(sink, channel, ids(6))
            assert_exactly_once(sink, f"{channel}-b", ids(6))
        finally:
            sink.reset(f"{channel}-b")
