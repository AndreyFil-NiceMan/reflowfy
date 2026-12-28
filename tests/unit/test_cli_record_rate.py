"""`reflowfy test` sends at the pipeline's rate limits, as an execution's workers do."""

import json
import time
from typing import Any, Dict, List, Optional

import pytest
from typer.testing import CliRunner

from reflowfy import AbstractPipeline, PushPipeline, RuntimeParams, job, start_pipeline
from reflowfy.cli.commands.preview_report import TestOptions
from reflowfy.cli.commands.test import RunRates, run_batch, run_pipeline_test
from reflowfy.cli.main import app
from reflowfy.core.record_rate import RecordRateNotSupported
from reflowfy.destinations.base import BaseDestination
from reflowfy.destinations.decorators import destination
from reflowfy.destinations.fan_out import fan_out
from reflowfy.execution.record_rate import LocalBucket, tokens_for
from reflowfy.store.token_bucket import Grant
from reflowfy.sources.static import StaticSource
from reflowfy.transformations.decorators import transformation

SENT: List[float] = []  # when each record reached a destination (monotonic)


class _Clocked(BaseDestination):
    """Notes when each record arrives; paced per slice, like Kafka."""

    record_pacing = "slices"

    def __init__(self, label: str = "a") -> None:
        super().__init__({"label": label})

    async def send(self, records: List[Any], metadata: Optional[Dict[str, Any]] = None) -> None:
        SENT.extend(time.monotonic() for _ in records)  # send_with_retry paces the slices

    async def health_check(self) -> bool:
        return True


class _Refused(_Clocked):
    record_pacing = "refuse"  # as a batch api_destination


class _Free(_Clocked):
    record_pacing = "none"  # as a pipeline_destination


class _Limited(AbstractPipeline[RuntimeParams]):
    name = "cli_rr_limited"
    record_rate_limit = 6000  # 100/s: a test of 25 records takes about 0.24 s

    def define_source(self, params: Any) -> Any:
        return StaticSource([{"n": i} for i in range(25)])

    def define_transformations(self, records: Any, params: Any) -> Any:
        return []

    def define_destination(self, records: Any, params: Any) -> Any:
        return _Clocked()


class _Unlimited(_Limited):
    name = "cli_rr_unlimited"
    record_rate_limit = None


class _FromHook(_Limited):
    name = "cli_rr_from_hook"
    record_rate_limit = None

    def define_record_rate_limit(self, params: Any) -> Optional[float]:
        return 3000


class _BadLimit(_Limited):
    name = "cli_rr_bad"

    def define_record_rate_limit(self, runtime_params: Any) -> float:
        return -1


class _TwoTokens(_Limited):
    name = "cli_rr_fan_out"

    def define_destination(self, records: Any, params: Any) -> Any:
        return fan_out(_Clocked("a"), _Clocked("b"))


class _Batch(_Limited):
    name = "cli_rr_batch_api"

    def define_destination(self, records: Any, params: Any) -> Any:
        return _Refused()


class _Broken(_Clocked):
    async def send(self, records: List[Any], metadata: Optional[Dict[str, Any]] = None) -> None:
        if len(SENT) + len(records) >= 25:  # the last slice, once every token was paid
            raise ValueError("broken")
        await super().send(records, metadata)


class _Failing(_Limited):
    name = "cli_rr_failing"

    def define_destination(self, records: Any, params: Any) -> Any:
        return _Broken()


class _Unhealthy(_Clocked):
    async def health_check(self) -> bool:
        return False


class _FailsHealth(_Limited):
    name = "cli_rr_unhealthy"

    def define_destination(self, records: Any, params: Any) -> Any:
        return _Unhealthy()


class _JobLimited(AbstractPipeline[RuntimeParams]):
    name = "cli_rr_jobs"
    rate_limit = 600  # 10 jobs/s: a job always waits for the next token

    def define_jobs(self, params: Any) -> Any:
        return [job([{"n": i}]) for i in range(6)]

    def define_transformations(self, records: Any, params: Any) -> Any:
        return []

    def define_destination(self, records: Any, params: Any) -> Any:
        return _Clocked()


class _Pushed(PushPipeline[RuntimeParams]):
    name = "cli_rr_push"
    records_per_job = 5
    record_rate_limit = 6000

    def define_transformations(self, records: Any, params: Any) -> Any:
        return []

    def define_destination(self, records: Any, params: Any) -> Any:
        return _Clocked()


@transformation
def cli_rr_ask(records: List[Any], params: Any) -> List[Any]:
    start_pipeline(_Pushed.name, records=[{"n": i} for i in range(5)])
    return records


class _Parent(_Limited):
    name = "cli_rr_parent"

    def define_transformations(self, records: Any, params: Any) -> Any:
        return [cli_rr_ask]


@pytest.fixture(autouse=True)
def _reset() -> None:
    SENT.clear()


def _invoke(*args: str) -> Any:
    return CliRunner().invoke(app, ["test", *args, "--no-input"])


def _json(*args: str) -> Dict[str, Any]:
    result = _invoke(*args, "--json")
    assert result.exit_code == 0, result.output
    return json.loads(result.stdout[result.stdout.index("{") :])


def _events(monkeypatch: pytest.MonkeyPatch) -> Dict[str, List[Dict[str, Any]]]:
    """The command's info lines by event (its logger stops propagating once set up)."""
    from reflowfy.cli.commands import test as test_cmd

    events: Dict[str, List[Dict[str, Any]]] = {}

    def info(*args: Any, extra: Optional[Dict[str, Any]] = None, **kwargs: Any) -> None:
        if extra and "event" in extra:
            events.setdefault(extra["event"], []).append(extra)

    monkeypatch.setattr(test_cmd.logger, "info", info)
    return events


def _within_rate(rate_per_minute: float) -> None:
    """Over every window, at most rate·T + the bucket's capacity (a second's worth)."""
    per_second = rate_per_minute / 60
    capacity = max(1.0, per_second)
    for i, start in enumerate(SENT):
        for j in range(i, len(SENT)):
            window = SENT[j] - start
            assert j - i + 1 <= per_second * window + capacity + 1


# ----- the bucket ------------------------------------------------------------------------


class _Clock:
    def __init__(self) -> None:
        self.now = 100.0

    def __call__(self) -> float:
        return self.now


async def test_the_bucket_starts_with_one_token_and_refills_at_its_rate() -> None:
    clock = _Clock()
    bucket = LocalBucket(600, clock=clock)  # 10/s

    assert await bucket.take("k", 5) == Grant(1, 10.0)
    assert await bucket.take("k", 5) == Grant(0, 10.0)
    clock.now += 0.35
    assert await bucket.take("k", 5) == Grant(3, 10.0, pytest.approx(0.5))


async def test_the_bucket_holds_a_second_at_most_and_one_token_at_least() -> None:
    clock = _Clock()
    fast, slow = LocalBucket(600, clock=clock), LocalBucket(6, clock=clock)
    await fast.take("k", 1)
    await slow.take("k", 1)
    clock.now += 60

    assert await fast.take("k", 100) == Grant(10, 10.0)
    assert await slow.take("k", 100) == Grant(1, 0.1)


def test_tokens_are_one_per_record_per_destination() -> None:
    records = [{"n": 1}, {"n": 2}]

    assert tokens_for(_Clocked(), records) == 2
    assert tokens_for(_Free(), records) == 0


# ----- what the run resolves -------------------------------------------------------------


def test_the_limits_are_resolved_once_per_run() -> None:
    rates = RunRates()

    assert rates.resolve(_FromHook(), {}) is True
    assert rates.resolve(_Unlimited(), {}) is False
    assert (rates.record_rate_limit, rates.rate_limit) == (3000.0, None)


@pytest.mark.parametrize("override, expected", [(1200.0, 1200.0), (0.0, None), (None, 6000.0)])
def test_the_override_replaces_the_pipelines_limit(
    override: Optional[float], expected: Optional[float]
) -> None:
    rates = RunRates(override)
    rates.resolve(_Limited(), {})

    assert rates.record_rate_limit == expected


async def test_with_no_limit_nothing_waits() -> None:
    rates = RunRates()
    rates.resolve(_Unlimited(), {})

    assert await rates.wait_for_job() == 0.0
    assert rates.record_pacer(_Clocked(), [{"n": 1}]) is None


# ----- reflowfy test ---------------------------------------------------------------------


def test_the_preview_sends_at_the_record_rate_and_says_so(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    result = _invoke(_Limited.name)

    assert result.exit_code == 0, result.output
    assert "Rate limit: 6000 records/min" in result.output
    assert "Paced by its record rate limit (6000/min): 25 records" in result.output
    SENT.clear()
    events = _events(monkeypatch)
    started = time.monotonic()
    run_pipeline_test(_Limited(), {}, TestOptions())

    assert len(SENT) == 25
    assert SENT[-1] - started >= 0.2  # 24 tokens after the first, at 100/s
    _within_rate(6000)
    assert events["record_rate_paced"][0]["record_rate_tokens"] == 25


def test_json_reports_the_record_rate() -> None:
    out = _json(_Limited.name, "--record-rate-limit", "12000")

    rate = out["batches"][0]["record_rate"]
    assert rate["records_per_minute"] == 12000
    assert rate["records"] == 25
    assert rate["wait_seconds"] > 0


def test_a_lifted_limit_sends_at_once() -> None:
    out = _json(_Limited.name, "--record-rate-limit", "0")

    assert "record_rate" not in out["batches"][0]
    assert SENT[-1] - SENT[0] < 0.1


def test_a_fan_out_pays_a_token_per_destination() -> None:
    out = _json(_TwoTokens.name)

    assert out["batches"][0]["record_rate"]["records"] == 50
    assert len(SENT) == 50
    _within_rate(6000)


def test_a_batch_api_destination_is_refused_under_a_limit_as_on_a_worker() -> None:
    result = _invoke(_Batch.name)

    assert result.exit_code == 1
    assert RecordRateNotSupported.__name__ in result.output


def test_a_bad_limit_fails_the_run() -> None:
    result = _invoke(_BadLimit.name)

    assert result.exit_code == 1
    assert "must be positive" in result.output


def test_a_job_rate_limit_spaces_the_jobs(monkeypatch: pytest.MonkeyPatch) -> None:
    out = _json(_JobLimited.name)
    events = _events(monkeypatch)
    run_pipeline_test(_JobLimited(), {}, TestOptions())

    assert out["batches"][0]["jobs"] == 6
    assert out["batches"][0]["rate_limit"]["jobs_per_minute"] == 600
    assert out["batches"][0]["rate_limit"]["wait_seconds"] > 0
    assert SENT[-1] - SENT[0] >= 0.45  # five more jobs at 10/s
    assert events["rate_limit_paced"][0]["rate_limit"] == 600


def test_the_jobs_of_a_push_run_share_one_bucket() -> None:
    reports = run_pipeline_test(
        _Pushed(), {"records": [{"n": i} for i in range(20)]}, TestOptions()
    )

    assert [r.record_rate_tokens for r in reports] == [5, 5, 5, 5]
    assert len(SENT) == 20
    _within_rate(6000)


def test_a_started_pipeline_has_its_own_limit_not_the_override() -> None:
    out = _json(_Parent.name, "--record-rate-limit", "60000")

    assert out["batches"][0]["record_rate"]["records_per_minute"] == 60000
    child = out["batches"][0]["children"][0]["batches"][0]
    assert child["record_rate"]["records_per_minute"] == 6000


def test_a_dry_run_checks_the_limit_and_waits_for_nothing() -> None:
    bad = run_batch(_BadLimit(), _BadLimit().define_jobs({}), {}, TestOptions(dry_run=True))
    limited = run_batch(_Limited(), _Limited().define_jobs({}), {}, TestOptions(dry_run=True))

    assert "must be positive" in str(bad.error)
    assert limited.ok and limited.record_rate_limit == 6000
    assert (limited.record_rate_tokens, SENT) == (0, [])


@destination(per_record=True)
def cli_rr_by_region(record: Any, runtime_params: Any) -> Any:
    return _Refused("eu") if record["n"] % runtime_params["regions"] else _Clocked("us")


class _ByRegion(_Limited):
    name = "cli_rr_by_region"

    def define_destination(self, records: Any, params: Any) -> Any:
        return cli_rr_by_region


def test_a_dry_run_refuses_a_destination_that_cannot_follow_the_limit() -> None:
    """It printed the records and ended well; every job of the real run then failed."""
    pipeline = _ByRegion()
    refused, taken = [
        run_batch(
            pipeline,
            pipeline.define_jobs({"regions": regions}),
            {"regions": regions},
            TestOptions(dry_run=True),
        )
        for regions in (2, 1)
    ]

    assert isinstance(refused.error, RecordRateNotSupported)
    assert taken.ok  # no record goes to the one that cannot


def test_what_a_failed_send_waited_is_still_reported() -> None:
    pipeline = _Failing()
    report = run_batch(pipeline, pipeline.define_jobs({}), {}, TestOptions())

    assert not report.ok
    assert report.record_rate_tokens == 25
    assert report.record_rate_wait_seconds > 0


def test_a_job_that_fails_its_health_check_paid_and_waited_for_nothing() -> None:
    pipeline = _FailsHealth()
    report = run_batch(pipeline, pipeline.define_jobs({}), {}, TestOptions())

    assert not report.ok
    assert (report.record_rate_tokens, report.record_rate_wait_seconds, SENT) == (0, 0.0, [])


def test_a_batch_outside_a_run_makes_its_own_buckets() -> None:
    pipeline = _Limited()
    report = run_batch(pipeline, pipeline.define_jobs({}), {}, TestOptions())

    assert report.record_rate_limit == 6000
    assert report.record_rate_tokens == 25


def test_live_cli_observes_each_success_and_dry_run_observes_none(monkeypatch):
    observed = []

    def observe(self, record, name, params):
        observed.append((record["n"], name))

    monkeypatch.setattr(_Limited, "on_record_sent", observe)
    run_pipeline_test(_Limited(), {}, TestOptions(dry_run=True))
    assert observed == []
    run_pipeline_test(_Limited(), {}, TestOptions())
    assert observed == [(i, "_Clocked") for i in range(25)]
