"""The history queries (``reflowfy.analytics.queries``) against a scripted ClickHouse:
what each statement is asked with, and how its rows become an answer. The statements
themselves run on a real ClickHouse in ``tests/e2e/test_analytics_api.py``."""

import base64
import json
import logging
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

import pytest

from reflowfy.analytics import queries as queries_module
from reflowfy.analytics.queries import (
    HistoryUnavailable,
    Queries,
    QueryError,
    TimeRange,
    decode_cursor,
    decode_run_cursor,
    encode_cursor,
    encode_run_cursor,
)
from reflowfy.analytics.times import to_ms
from reflowfy.contracts.run_list import RunFilters, RunGroup, RunOrder, RunPosition
from reflowfy.observability import metrics

T0 = datetime(2026, 12, 20, 8, 0, tzinfo=timezone.utc)
WINDOW = TimeRange(T0 - timedelta(days=1), T0)


class Scripted:
    """Answers each query with the rows scripted for it, in order."""

    def __init__(self, *answers: Any) -> None:
        self.answers = list(answers)
        self.asked: List[Tuple[str, Dict[str, Any]]] = []
        self.closed = 0

    def query_named(self, sql: str, parameters: Dict[str, Any]) -> List[Dict[str, Any]]:
        self.asked.append((sql, parameters))
        answer = self.answers.pop(0)
        if isinstance(answer, BaseException):
            raise answer
        return answer

    def close(self) -> None:
        self.closed += 1


def asking(*answers: Any) -> Tuple[Queries, Scripted]:
    client = Scripted(*answers)
    return Queries("rf", lambda: client), client


EXECUTION = {
    "execution_id": "e1",
    "pipeline_name": "orders",
    "state": "failed",
    "triggered_by": "api",
    "mode": "",
    "parent_execution_id": "",
    "depth": 0,
    "total_jobs": 2,
    "jobs_completed": 1,
    "jobs_failed": 1,
    "jobs_deduplicated": 0,
    "jobs_skipped": 1,
    "records_in": 5,
    "records_out": 3,
    "records_skipped": 1,
    "records_deduplicated": 0,
    "error_message": "postgresql://u:pw@h/db down",
    "created_at": T0 - timedelta(hours=2),
    "started_at": None,
    "completed_at": T0 - timedelta(hours=1),
}
JOB = {
    "job_id": "j1",
    "execution_id": "e1",
    "pipeline_name": "orders",
    "outcome": "failed",
    "error_type": "KeyError",
    "error_message": "https://u:pw@api/x refused",
    "attempts": 1,
    "retry_count": 2,
    "records_input": 5,
    "records_output": 0,
    "records_skipped": 0,
    "records_deduplicated": 0,
    "destination_type": "",
    "duration_ms": 12.0,
    "skip_reason": "",
    "created_at": T0 - timedelta(hours=2),
    "completed_at": T0 - timedelta(hours=1),
}


class TestFloat:
    def test_an_empty_aggregate_is_none_and_a_number_stays(self) -> None:
        """ClickHouse answers a percentile over no rows as ``nan``."""
        assert queries_module.float_or_none(float("nan")) is None
        assert queries_module.float_or_none("12.5") == 12.5
        assert queries_module.float_or_none(0) == 0.0
        assert queries_module.float_or_none(float("inf")) == float("inf")


class TestTimeRange:
    def test_defaults_to_the_last_day(self) -> None:
        window = TimeRange.of(None, None, 30, now=T0)
        assert (window.start, window.end) == (T0 - timedelta(days=1), T0)

    def test_a_time_without_a_zone_is_utc(self) -> None:
        window = TimeRange.of(datetime(2026, 12, 19, 8), datetime(2026, 12, 20, 8), 30)
        assert window == WINDOW
        assert window.window() == {
            "start": "2026-12-19T08:00:00+00:00",
            "end": "2026-12-20T08:00:00+00:00",
        }

    def test_an_empty_range_is_refused(self) -> None:
        with pytest.raises(QueryError, match="from must be before to"):
            TimeRange.of(T0, T0, 30)

    def test_a_range_past_the_history_kept_is_refused(self) -> None:
        with pytest.raises(QueryError, match="at most 7 days"):
            TimeRange.of(T0 - timedelta(days=8), T0, 7)

    @pytest.mark.parametrize(
        ("start", "end"),
        [
            (None, datetime(1, 1, 1, 5)),  # a day before it is before the calendar
            (datetime(1, 1, 1, tzinfo=timezone(timedelta(hours=5))), None),
            (None, datetime(9999, 12, 31, 23, tzinfo=timezone(timedelta(hours=-5)))),
        ],
    )
    def test_a_time_no_history_can_hold_is_refused(
        self, start: Optional[datetime], end: Optional[datetime]
    ) -> None:
        with pytest.raises(QueryError, match="times are from 1970 to 2298"):
            TimeRange.of(start, end, 30, now=T0)


class TestCursors:
    def test_a_cursor_of_a_time_no_history_can_hold_is_refused(self) -> None:
        with pytest.raises(QueryError, match="times are from"):
            decode_cursor(encode_cursor("0001-01-01T00:00:00+05:00", "e1"))

    def test_a_cursor_round_trips(self) -> None:
        at = (T0 - timedelta(hours=2)).isoformat()
        assert decode_cursor(encode_cursor(at, "e|1")) == (T0 - timedelta(hours=2), "e|1")

    @pytest.mark.parametrize("cursor", ["%%%", "bm90LWEtdGltZXxl", "\u00e9"])
    def test_a_cursor_no_answer_gave_is_refused(self, cursor: str) -> None:
        with pytest.raises(QueryError, match="cursor"):
            decode_cursor(cursor)

    def test_a_postgres_time_is_cut_to_milliseconds(self) -> None:
        assert to_ms(datetime(2026, 1, 1, 0, 0, 0, 123456)) == datetime(
            2026, 1, 1, 0, 0, 0, 123000, tzinfo=timezone.utc
        )


class TestAsking:
    def test_values_are_parameters_and_the_database_is_the_settings(self) -> None:
        queries, client = asking([])
        queries.errors("x'; DROP TABLE jobs --", WINDOW, 4)
        sql, parameters = client.asked[0]
        assert "DROP" not in sql and "FROM rf.job_outcomes" in sql
        assert parameters["pipeline"] == "x'; DROP TABLE jobs --"
        # times go as text to the millisecond, whatever the client would make of a datetime
        assert (parameters["start"], parameters["end"]) == (
            "2026-12-19 08:00:00.000",
            "2026-12-20 08:00:00.000",
        )

    def test_one_client_answers_every_read_until_closed(self) -> None:
        made: List[Scripted] = []

        def connect() -> Scripted:
            made.append(Scripted([], [], []))
            return made[-1]

        queries = Queries("rf", connect)
        queries.errors("orders", WINDOW, 4)
        queries.skip_reasons("orders", WINDOW)  # two statements
        assert len(made) == 1 and len(made[0].asked) == 3 and made[0].closed == 0
        queries.close()
        queries.close()  # nothing left to close
        assert made[0].closed == 1

    def test_a_reason_an_older_release_copied_is_masked(self) -> None:
        def row(password: str, count: int, seen: datetime, **more: Any) -> Dict[str, Any]:
            reason = f"down postgresql://u:{password}@db/x"
            return {"reason": reason, "count": count, "last_seen": seen, **more}

        later = T0 + timedelta(hours=1)
        records = [row("one", 3, T0, step_name="s"), row("two", 2, later, step_name="s")]
        queries, _ = asking(records, [row("one", 1, T0)])
        answer = queries.skip_reasons("orders", WINDOW)
        shown = {"reason": "down postgresql://u:***@db/x"}
        assert answer["records"] == [
            {"step": "s", **shown, "count": 5, "last_seen": later.isoformat()}
        ]
        assert answer["jobs"] == [{"step": None, **shown, "count": 1, "last_seen": T0.isoformat()}]

        job = queries_module.history_job({**JOB, "skip_reason": "down postgresql://u:pw@db/x"})
        assert job["skip_reason"] == shown["reason"]

    def test_a_clickhouse_that_fails_is_unavailable_counted_and_logged(self, caplog: Any) -> None:
        queries, client = asking(ConnectionError("refused: value 42"))
        errors = metrics.analytics_query_errors_total.labels(query="pipeline_steps")
        before = errors._value.get()
        with caplog.at_level(logging.WARNING, logger=queries_module.__name__):
            with pytest.raises(HistoryUnavailable, match="ConnectionError") as raised:
                queries.steps("orders", WINDOW)
        assert "42" not in str(raised.value)
        assert errors._value.get() - before == 1
        (record,) = [r for r in caplog.records if r.event == "analytics_query_failed"]
        assert (record.query, record.error_type) == ("pipeline_steps", "ConnectionError")
        assert "42" not in record.getMessage() and client.closed == 1

    def test_a_client_that_cannot_be_made_is_unavailable(self) -> None:
        def refuse() -> Any:
            raise OSError("no route")

        with pytest.raises(HistoryUnavailable):
            Queries("rf", refuse).steps("orders", WINDOW)

    def test_a_query_is_timed_and_logged_at_debug(self, caplog: Any) -> None:
        queries, _ = asking([])

        def count() -> float:
            # None before the first query of this kind in this process.
            return sum(
                x.value
                for metric in metrics.analytics_query_seconds.collect()
                for x in metric.samples
                if x.name.endswith("_count") and x.labels == {"query": "pipeline_errors"}
            )

        before = count()
        with caplog.at_level(logging.DEBUG, logger=queries_module.__name__):
            queries.errors("orders", WINDOW, 4)
        (record,) = [r for r in caplog.records if r.event == "analytics_query"]
        assert (record.query, record.rows) == ("pipeline_errors", 0)
        assert count() - before == 1


class TestOverview:
    def test_hours_and_totals_by_outcome(self) -> None:
        hour = T0 - timedelta(hours=1)
        by_hour = {"of_hour": 1, "pipeline_name": ""}
        pipelines = [
            {
                "of_hour": 0,
                "hour": hour,
                "pipeline_name": f"p{n:02}",
                "outcome": "failed",
                "jobs": 1,
                "records_out": 0,
            }
            for n in range(11)
        ]
        queries, client = asking(
            [
                {**by_hour, "hour": hour, "outcome": "completed", "jobs": 3, "records_out": 30},
                {**by_hour, "hour": hour, "outcome": "failed", "jobs": 1, "records_out": 0},
                {**by_hour, "hour": T0, "outcome": "completed", "jobs": 4, "records_out": 8},
                *pipelines,
            ],
        )
        answer = queries.overview(WINDOW)
        assert answer["jobs"] == 8 and answer["failures"] == 1
        assert answer["jobs_by_outcome"] == {"completed": 7, "failed": 1}
        assert answer["records_out"] == 38 and answer["success_rate"] == 0.875
        assert len(client.asked) == 1  # one read, so the pipelines are those of the totals
        assert answer["top_failing"] == [{"pipeline": f"p{n:02}", "failures": 1} for n in range(10)]
        assert answer["hourly"][0] == {
            "hour": hour.isoformat(),
            "jobs": {"completed": 3, "failed": 1},
            "records_out": 30,
        }

    def test_no_jobs_has_no_success_rate(self) -> None:
        queries, _ = asking([])
        answer = queries.overview(WINDOW)
        assert (answer["jobs"], answer["success_rate"], answer["hourly"]) == (0, None, [])


class TestPipelines:
    def test_runs_jobs_and_times_per_pipeline(self) -> None:
        day = T0 - timedelta(hours=8)
        queries, _ = asking(
            [
                {
                    "pipeline_name": "orders",
                    "state": "completed",
                    "runs": 3,
                    "records_in": 9,
                    "records_out": 8,
                    "last_run_at": T0 - timedelta(hours=3),
                },
                {
                    "pipeline_name": "orders",
                    "state": "failed",
                    "runs": 1,
                    "records_in": 1,
                    "records_out": 0,
                    "last_run_at": T0 - timedelta(hours=1),
                },
            ],
            [{"pipeline_name": "orders", "last_state": "failed"}],
            [
                {"pipeline_name": "orders", "day": day, "jobs": 5, "failures": 2},
                {"pipeline_name": "idle", "day": day, "jobs": 1, "failures": 0},
            ],
            [
                {"pipeline_name": "orders", "q": [10.0, 95.0, 99.0]},
                {"pipeline_name": "idle", "q": [float("nan")] * 3},
            ],
        )
        idle, orders = queries.pipelines(WINDOW)["pipelines"]
        assert orders["runs"] == 4 and orders["runs_by_state"] == {"completed": 3, "failed": 1}
        assert (orders["failures"], idle["failures"]) == (2, 0)
        assert orders["success_rate"] == 0.75 and orders["last_state"] == "failed"
        assert (orders["records_in"], orders["records_out"], orders["jobs"]) == (10, 8, 5)
        assert (orders["job_p50_ms"], orders["job_p95_ms"]) == (10.0, 95.0)
        assert orders["last_run_at"] == (T0 - timedelta(hours=1)).isoformat()
        assert orders["daily_jobs"] == [{"day": day.isoformat(), "jobs": 5}]
        # jobs finished in the range, but no run ended in it
        assert (idle["runs"], idle["success_rate"], idle["job_p95_ms"]) == (0, None, None)


class TestTimeseries:
    def test_an_hour_or_more_reads_the_rollup(self) -> None:
        queries, client = asking([{"at": T0, "value": 4}])
        answer = queries.timeseries("orders", "failures", "1h", WINDOW)
        sql, parameters = client.asked[0]
        assert "rf.pipeline_hourly" in sql and "sum(jobs)" in sql
        assert parameters["outcome"] == "failed" and parameters["step"] == 3600
        assert answer["points"] == [{"at": T0.isoformat(), "value": 4.0}]

    def test_under_an_hour_reads_the_jobs(self) -> None:
        queries, client = asking([{"at": T0, "value": float("nan")}])
        answer = queries.timeseries("orders", "p95_duration", "5m", WINDOW)
        sql, parameters = client.asked[0]
        assert "rf.job_outcomes" in sql and "quantileTDigest(0.95)" in sql
        assert "outcome" not in parameters
        assert answer["points"] == [{"at": T0.isoformat(), "value": None}]

    @pytest.mark.parametrize("interval", ["5m", "1h"])
    def test_a_count_takes_off_the_endings_of_a_job_that_ended_again(self, interval: str) -> None:
        """What that comes to is seen on a ClickHouse
        (``test_a_job_that_ended_again_is_counted_by_its_last_ending``)."""
        queries, client = asking([], [], [])
        queries.timeseries("orders", "jobs", interval, WINDOW)
        queries.timeseries("orders", "records_out", interval, WINDOW)
        queries.timeseries("orders", "p95_duration", interval, WINDOW)
        jobs, records, slow = client.asked
        for sql, parameters in (jobs, records):
            assert "ended < last" in sql and "HAVING sum(jobs) > 0" in sql
            assert (parameters["pipeline"], parameters["failed"]) == ("orders", "failed")
        assert "ended < last" not in slow[0]  # each ending took its time

    @pytest.mark.parametrize(
        ("metric", "interval", "said"),
        [("rows; DROP", "1h", "metric is one of"), ("jobs", "1s", "interval is one of")],
    )
    def test_only_the_listed_metrics_and_intervals(
        self, metric: str, interval: str, said: str
    ) -> None:
        queries, client = asking()
        with pytest.raises(QueryError, match=said):
            queries.timeseries("orders", metric, interval, WINDOW)
        assert client.asked == []

    def test_too_many_points_is_refused(self) -> None:
        queries, _ = asking()
        with pytest.raises(QueryError, match="at most 2000 points"):
            queries.timeseries("orders", "jobs", "5m", TimeRange(T0 - timedelta(days=30), T0))


class TestErrors:
    def test_every_pipelines_failures_with_when_they_were(self) -> None:
        found = {
            "error_type": "KeyError",
            "failures": 3,
            "failed_jobs": 2,
            "runs": 2,
            "first_seen": T0 - timedelta(hours=5),
            "last_seen": T0,
            "sample": ("https://u:pw@h down", "j1", "e1"),
            "pipelines": ["orders", "refunds"],
        }
        queries, client = asking(
            [
                {**found, "by_part": ([0, 3], [1, 2])},
                {**found, "error_type": "", "failures": 1, "by_part": ([1], [1])},
            ],
        )
        key, untyped = queries.errors_across(WINDOW, 4)["errors"]
        assert key["pipelines"] == ["orders", "refunds"] and key["over_time"] == [1, 0, 0, 2]
        assert "pw" not in key["sample_message"]
        assert (untyped["error_type"], untyped["over_time"]) == ("unknown", [0, 1, 0, 0])
        [(sql, parameters)] = client.asked  # one read, so the parts add up to the failures
        assert sql.endswith("ORDER BY failures DESC, error_type")  # every type, not the first few
        assert parameters["pipeline"] == ""
        assert parameters["parts"] == 4
        assert parameters["span_ms"] == (WINDOW.end - WINDOW.start).total_seconds() * 1000


class TestOnePipeline:
    def test_errors_mask_the_sample_and_name_an_untyped_one(self) -> None:
        row = {
            "error_type": "",
            "failures": 3,
            "failed_jobs": 2,
            "runs": 1,
            "first_seen": T0 - timedelta(hours=5),
            "last_seen": T0,
            "sample": ("postgresql://u:pw@h/db down", "j1", "e1"),
            "pipelines": ["orders"],
            "by_part": ([3, 1], [2, 1]),
        }
        queries, client = asking([row])
        (error,) = queries.errors("orders", WINDOW, 4)["errors"]
        assert error["error_type"] == "unknown" and "pw" not in error["sample_message"]
        assert (error["failures"], error["failed_jobs"], error["runs"]) == (3, 2, 1)
        assert error["over_time"] == [0, 1, 0, 2]
        [(sql, parameters)] = client.asked
        assert (parameters["failed"], parameters["parts"]) == ("failed", 4)
        assert (error["sample_job_id"], error["sample_execution_id"]) == ("j1", "e1")
        assert parameters["pipeline"] == "orders" and "pipelines" not in error
        assert sql.endswith("ORDER BY failures DESC, error_type")  # every type, not the first few

    def test_the_attempts_job_retry_ran_again_are_failures_of_their_own_type(self) -> None:
        """Both lists of error types count them with the same statement; what it counts is seen
        on a ClickHouse (``test_what_a_row_keeps_of_its_failures_is_counted_once``)."""
        queries, client = asking([], [])
        queries.errors("orders", WINDOW, 4)
        queries.errors_across(WINDOW, 4)
        one, every = (sql for sql, _ in client.asked)
        assert one == every and "error_history" in one
        assert "(outcome = {failed:String} OR retry_count > 0)" in one
        # A job made after the range cannot have failed in it: its texts are not gathered.
        assert "created_at < {end:DateTime64(3, 'UTC')}" in one

    def test_no_job_to_open_when_none_is_still_failed(self) -> None:
        """Each job that failed with the type worked later: "a failing job" opened one."""
        row = {
            "error_type": "TimeoutError",
            "failures": 2,
            "failed_jobs": 0,
            "runs": 1,
            "first_seen": T0,
            "last_seen": T0,
            "sample": ("slow", "j9", "e9"),
            "pipelines": ["orders"],
            "by_part": ([0], [2]),
        }
        queries, client = asking([row])
        (error,) = queries.errors("orders", WINDOW, 4)["errors"]
        assert (error["sample_job_id"], error["sample_execution_id"]) == (None, None)
        assert error["sample_message"] == "slow"
        assert "(still_failed, failure.1)) AS sample" in client.asked[0][0]

    def test_steps_slowest_first_with_a_skip_rate(self) -> None:
        queries, _ = asking(
            [
                {
                    "step_name": "enrich",
                    "mode": "per_record",
                    "runs": 2,
                    "q": [1.0, 9.0, 12.0],
                    "records_in": 10,
                    "records_out": 8,
                    "records_skipped": 2,
                },
                {
                    "step_name": "route",
                    "mode": "route",
                    "runs": 2,
                    "q": [float("nan")] * 3,
                    "records_in": 0,
                    "records_out": 0,
                    "records_skipped": 0,
                },
            ]
        )
        enrich, route = queries.steps("orders", WINDOW)["steps"]
        assert (enrich["p50_ms"], enrich["p95_ms"], enrich["p99_ms"]) == (1.0, 9.0, 12.0)
        assert enrich["skip_rate"] == 0.2
        assert (route["p95_ms"], route["skip_rate"]) == (0.0, None)

    def test_skip_reasons_for_records_and_for_jobs(self) -> None:
        queries, client = asking(
            [{"step_name": "enrich", "reason": "no price", "count": 4, "last_seen": T0}],
            [{"reason": "empty slice", "count": 2, "last_seen": T0}],
        )
        answer = queries.skip_reasons("orders", WINDOW)
        assert answer["records"] == [
            {"step": "enrich", "reason": "no price", "count": 4, "last_seen": T0.isoformat()}
        ]
        assert answer["jobs"][0]["step"] is None and answer["jobs"][0]["count"] == 2
        assert client.asked[1][1]["skipped"] == "skipped"


class TestRuns:
    def test_a_list_is_filtered_and_paged_by_parameters(self) -> None:
        queries, client = asking([EXECUTION])
        filters = RunFilters(
            pipelines=("orders", "refunds"),
            states=("failed",),
            triggers=("api",),
            jobs=("failed",),
            id_prefix="E1",
            active_since=T0 - timedelta(hours=2),
        )
        last = RunPosition(T0 - timedelta(hours=1), "e9")
        (row,) = queries.executions(WINDOW, filters, RunOrder(), last, limit=11, now=T0, idle={})
        sql, parameters = client.asked[0]
        assert parameters["active_since"] == "2026-12-20 06:00:00.000"
        assert "executions FINAL" in sql and "ORDER BY created_at DESC, execution_id DESC" in sql
        assert parameters["pipelines"] == ["orders", "refunds"]
        assert (parameters["states"], parameters["triggers"]) == (["failed"], ["api"])
        assert (parameters["jobs"], parameters["id_prefix"]) == (["failed"], "e1")
        assert (parameters["last"], parameters["last_id"], parameters["limit"]) == (
            "2026-12-20 07:00:00.000",
            "e9",
            11,
        )
        assert row["source"] == "history" and row["mode"] is None
        assert row["parent_execution_id"] is None and "pw" not in row["error_message"]
        assert row["started_at"] is None

    def test_the_runs_with_jobs_are_all_but_those_without(self) -> None:
        queries, client = asking([])
        queries.executions(
            WINDOW, RunFilters(jobs=("some",)), RunOrder(), None, limit=5, now=T0, idle={}
        )
        sql, parameters = client.asked[0]
        without = "(state = {completed:String} AND total_jobs = 0)"
        assert f"{{without_jobs:String}}) AND {without})" in sql
        assert f"{{with_jobs:String}}) AND NOT {without})" in sql
        assert (parameters["jobs"], parameters["with_jobs"]) == (["some"], "some")

    def test_a_list_in_another_order_goes_on_after_the_last_value(self) -> None:
        queries, client = asking([])
        order = RunOrder("jobs", descending=False)
        queries.executions(
            WINDOW, RunFilters(), order, RunPosition(12, "e9"), limit=5, now=T0, idle={}
        )
        sql, parameters = client.asked[0]
        assert "ORDER BY toInt64(total_jobs) ASC, execution_id ASC" in sql
        assert "toInt64(total_jobs) > {last:Int64}" in sql and parameters["last"] == 12

    def test_a_run_lasts_until_the_list_was_first_read_at_most(self) -> None:
        queries, client = asking([])
        queries.executions(
            WINDOW, RunFilters(), RunOrder("duration"), None, limit=5, now=T0, idle={}
        )
        sql, parameters = client.asked[0]
        assert "if(started_at <= {now:DateTime64(3, 'UTC')}, started_at, NULL)" in sql
        assert "least(completed_at, {now:" in sql and parameters["now"] == "2026-12-20 08:00:00.000"

    def test_the_time_a_run_lay_ended_is_taken_off_what_it_lasted(self) -> None:
        queries, client = asking([])
        order = RunOrder("duration")
        queries.executions(
            WINDOW, RunFilters(), order, None, limit=5, now=T0, idle={"e1": 7, "e2": 9}
        )
        sql, parameters = client.asked[0]
        assert "- arrayElement({idle_ms:Array(Int64)}, indexOf({idle_ids:Array(String)}" in sql
        assert (parameters["idle_ids"], parameters["idle_ms"]) == (["e1", "e2"], [7, 9])

    def test_the_runs_are_counted_by_what_a_list_is_filtered_by(self) -> None:
        found = {"pipeline_name": "orders", "state": "failed", "triggered_by": "", "runs": "3"}
        queries, client = asking([{**found, "failed": 1, "none": 0}], [])
        groups = queries.run_groups(WINDOW, RunFilters(id_prefix="e"))
        assert groups == [RunGroup("orders", "failed", None, True, False, 3)]
        assert queries.run_groups(WINDOW, RunFilters(), ["e1"]) == []
        (_, every), (some_sql, some) = client.asked
        assert "NOT has({without:Array(String)}, execution_id)" in some_sql
        assert every["without"] == [] and some["without"] == ["e1"]

    @pytest.mark.parametrize(
        "order, value",
        [
            (RunOrder(), T0),
            (RunOrder("pipeline", False), "orders"),
            (RunOrder("duration"), 1500),
        ],
    )
    def test_a_cursor_holds_the_place_the_order_and_the_time_open_runs_last_to(
        self, order: RunOrder, value: Any
    ) -> None:
        position = RunPosition(value, "e1")
        cursor = encode_run_cursor(position, order, T0)
        assert decode_run_cursor(cursor, order) == (position, T0)
        with pytest.raises(QueryError, match="another order"):
            decode_run_cursor(cursor, RunOrder("jobs"))

    @pytest.mark.parametrize(
        "parts",
        [
            ["jobs", True, "3", "e1", T0.isoformat()],  # a value of another type
            ["jobs", True, 3, 7, T0.isoformat()],
            ["jobs", True, 3, "e1", "soon"],
            ["jobs", True, 3, "e1", None],
            ["jobs", True, 3, "e\0", T0.isoformat()],  # a character Postgres refuses
            ["jobs", True, 3, "e\ud800", T0.isoformat()],
            ["jobs"],
            7,
        ],
    )
    def test_a_cursor_no_answer_gave_is_refused(self, parts: Any) -> None:
        cursor = base64.urlsafe_b64encode(json.dumps(parts).encode()).decode()
        with pytest.raises(QueryError, match="not one an answer gave"):
            decode_run_cursor(cursor, RunOrder("jobs"))

    def test_a_run_carries_its_jobs_and_records_under_the_live_lists_names(self) -> None:
        """What the console's list shows per run: how many jobs ended each way."""
        queries, client = asking([EXECUTION])
        (row,) = queries.executions(
            WINDOW, RunFilters(), RunOrder(), None, limit=5, now=T0, idle={}
        )
        assert "jobs_failed" in client.asked[0][0] and "jobs_deduplicated" in client.asked[0][0]
        assert (row["jobs_completed"], row["jobs_failed"], row["deduplicated_jobs"]) == (2, 1, 0)
        assert (row["records_skipped"], row["records_deduplicated"]) == (1, 0)

    def test_completed_counts_what_the_execution_row_counts(self) -> None:
        """History keeps the jobs by outcome; the live list's ``jobs_completed`` also holds
        the jobs dropped by ``SkipJob`` and the deduplicated ones (so do the rows of
        ``GET /executions``): a run's numbers stay the same once it is read from history."""
        ended = {**EXECUTION, "jobs_completed": 3, "jobs_skipped": 2, "jobs_deduplicated": 4}
        queries, _ = asking([ended])
        (row,) = queries.executions(
            WINDOW, RunFilters(), RunOrder(), None, limit=5, now=T0, idle={}
        )
        assert (row["jobs_completed"], row["jobs_failed"], row["deduplicated_jobs"]) == (9, 1, 4)

    def test_the_first_page_has_no_position(self) -> None:
        queries, client = asking([])
        queries.executions(WINDOW, RunFilters(), RunOrder(), None, limit=5, now=T0, idle={})
        parameters = client.asked[0][1]
        assert "last" not in parameters
        assert (parameters["pipelines"], parameters["triggers"], parameters["jobs"]) == ([], [], [])

    def test_a_run_not_in_the_history_is_none(self) -> None:
        queries, _ = asking([])
        assert queries.execution("gone") is None

    def test_a_runs_breakdown(self) -> None:
        queries, client = asking(
            [EXECUTION],
            [{"outcome": "completed", "jobs": 1}, {"outcome": "failed", "jobs": 1}],
            [{"min_ms": 1.0, "q": [2.0, 3.0, 4.0], "max_ms": 5.0, "attempts": 4}],
            [{"failures": 13}],
            [
                {
                    "job_id": "j1",
                    "outcome": "failed",
                    "duration_ms": 5.0,
                    "records_output": 0,
                    "completed_at": T0,
                }
            ],
        )
        execution = queries.execution("e1")
        assert execution is not None
        detail = queries.execution_detail(execution)
        assert detail["jobs_by_outcome"] == {"completed": 1, "failed": 1}
        # Every failed attempt, those job_retry ran again and those of a cancelled job too.
        assert detail["failures"] == 13
        [failures] = [sql for sql, _ in client.asked if "AS failures" in sql]
        assert "sum(retry_count" in failures and "{cancelled:String}" not in failures
        assert detail["durations"] == {
            "min_ms": 1.0,
            "p50_ms": 2.0,
            "p90_ms": 3.0,
            "p99_ms": 4.0,
            "max_ms": 5.0,
        }
        assert detail["slowest_jobs"][0]["job_id"] == "j1"
        # the pipeline leads the job table's key: every read names it
        assert all(p["pipeline"] == "orders" for _, p in client.asked[1:])

    def test_a_run_with_no_job_has_no_durations(self) -> None:
        queries, _ = asking(
            [],
            [{"attempts": 0, "q": [0, 0, 0], "min_ms": 0, "max_ms": 0}],
            [{"failures": 0}],
            [],
        )
        detail = queries.execution_detail({"execution_id": "e1", "pipeline_name": "orders"})
        assert set(detail["durations"].values()) == {None} and detail["slowest_jobs"] == []

    def test_a_runs_jobs_filtered_and_paged(self) -> None:
        queries, client = asking([JOB])
        (job,) = queries.execution_jobs(
            {"execution_id": "e1", "pipeline_name": "orders"},
            outcome="failed",
            error_type="KeyError",
            before=(T0, "j9"),
            limit=3,
        )
        parameters = client.asked[0][1]
        assert (parameters["outcome"], parameters["error_type"]) == ("failed", "KeyError")
        assert (parameters["paged"], parameters["before_id"], parameters["limit"]) == (1, "j9", 3)
        assert "pw" not in job["error_message"] and job["destination_type"] is None
        assert job["skip_reason"] is None and job["retry_count"] == 2

    def test_a_runs_jobs_first_page(self) -> None:
        queries, client = asking([])
        queries.execution_jobs(
            {"execution_id": "e1", "pipeline_name": "orders"},
            outcome=None,
            error_type=None,
            before=None,
            limit=3,
        )
        assert client.asked[0][1]["paged"] == 0


def _start(child: str, parent: str, depth: int, state: Any = "completed") -> Dict[str, Any]:
    return {
        "execution_id": child,
        "parent_execution_id": parent,
        "parent_job_id": "j1",
        "target": "child",
        "status": "started",
        "records": 3,
        "depth": depth,
        "error": "",
        "state": state,
    }


class TestLineage:
    def test_level_by_level_until_no_child(self) -> None:
        queries, client = asking(
            [_start("c1", "e1", 1), _start("c2", "e1", 1, state="")],
            [_start("g1", "c1", 2)],
            [],
        )
        answer = queries.lineage("e1", 10)
        assert [c["execution_id"] for c in answer["children"]] == ["c1", "c2", "g1"]
        assert answer["children"][1]["state"] is None and not answer["truncated"]
        assert client.asked[1][1]["parents"] == ["c1", "c2"]
        assert client.asked[2][1]["parents"] == ["g1"]

    def test_no_deeper_than_the_chain_limit(self) -> None:
        queries, client = asking([_start("c1", "e1", 1)], [_start("c2", "c1", 2)])
        answer = queries.lineage("e1", 2)
        assert len(answer["children"]) == 2 and len(client.asked) == 2

    def test_more_children_than_listed_is_truncated(self, monkeypatch: Any) -> None:
        monkeypatch.setattr(queries_module, "MAX_LINEAGE", 2)
        queries, client = asking([_start(f"c{i}", "e1", 1) for i in range(3)])
        answer = queries.lineage("e1", 10)
        assert len(answer["children"]) == 2 and answer["truncated"]
        assert client.asked[0][1]["limit"] == 3


class TestJob:
    def test_every_attempt_with_its_steps(self) -> None:
        first, second = T0 - timedelta(hours=2), T0 - timedelta(hours=1)
        attempt = {
            **JOB,
            "error_traceback": "Traceback ... postgresql://u:pw@h/db",
            "error_history": [{"type": "KeyError", "message": "'x'", "at": first}],
            "trace_id": "t2",
            "trace_kept": True,
            "error_trace_ids": ["t1"],
            "step_retries": {"source:Sql": 2},
            "started_pipelines": {"child": 1},
        }
        step = {
            "step_index": 0,
            "step_name": "enrich",
            "mode": "sync",
            "concurrency": None,
            "duration_ms": 3.0,
            "records_in": 5,
            "records_out": 4,
            "records_skipped": 1,
            "skip_reasons": {"no price": 1},
        }
        queries, client = asking(
            [
                {**attempt, "completed_at": second, "outcome": "completed"},
                {
                    **attempt,
                    "completed_at": first,
                    "error_history": [("KeyError", "'y'", None)],
                    # a row copied before these columns were added
                    "trace_id": "",
                    "trace_kept": False,
                    "error_trace_ids": [],
                },
            ],
            [
                {**step, "completed_at": second},
                {
                    **step,
                    "completed_at": second,
                    "step_index": 1,
                    "concurrency": 8,
                    "skip_reasons": {"no https://h/x?token=a": 1, "no https://h/x?token=b": 2},
                },
            ],
        )
        latest, earlier = queries.job("j1", None)
        assert client.asked[0][1] == {"job_id": "j1"}
        # found by its id alone, its steps are still read by the table's keys: the
        # attempts name the run and when they ended
        steps_sql, steps_asked = client.asked[1]
        assert "pipeline_name = {pipeline:String}" in steps_sql
        assert steps_asked == {
            "job_id": "j1",
            "pipeline": JOB["pipeline_name"],
            "execution_id": JOB["execution_id"],
            "first": "2026-12-20 06:00:00.000",
            "last": "2026-12-20 07:00:00.000",
        }
        assert latest["outcome"] == "completed" and len(latest["steps"]) == 2
        assert latest["steps"][0]["skip_reasons"] == {"no price": 1}
        assert latest["steps"][1]["concurrency"] == 8
        assert latest["steps"][1]["skip_reasons"] == {"no https://h/x?token=***": 3}
        assert latest["error_history"] == [
            {"type": "KeyError", "message": "'x'", "at": first.isoformat(), "trace_id": "t1"}
        ]
        assert "pw" not in latest["error_traceback"]
        assert (latest["step_retries"], latest["started_pipelines"]) == (
            {"source:Sql": 2},
            {"child": 1},
        )
        # the earlier attempt ran no step that was stored; a plain tuple reads the same
        assert earlier["steps"] == []
        assert earlier["error_history"] == [
            {"type": "KeyError", "message": "'y'", "at": None, "trace_id": None}
        ]
        assert (latest["trace_id"], latest["trace_kept"]) == ("t2", True)
        assert (earlier["trace_id"], earlier["trace_kept"]) == (None, False)

    def test_with_its_run_the_read_uses_the_keys(self) -> None:
        queries, client = asking([])
        assert queries.job("j1", {"execution_id": "e1", "pipeline_name": "orders"}) == []
        sql, parameters = client.asked[0]
        assert "pipeline_name = {pipeline:String}" in sql
        assert parameters == {"job_id": "j1", "pipeline": "orders", "execution_id": "e1"}
        assert len(client.asked) == 1  # no job: its steps are not asked for
