"""JobRetryConfig: which errors are retried, the backoff, and its trip through the job message."""

import asyncio
from typing import Any

import httpx
import pytest

from reflowfy.core.abstract_pipeline import AbstractPipeline
from reflowfy.core.exceptions import PipelineError, RecordValidationError
from reflowfy.core.job_retry import (
    ERROR_HISTORY_MAX,
    JobRetryConfig,
    _load_type,  # pyright: ignore[reportPrivateUsage]
    describe_error,
    error_chain,
)
from reflowfy.core.record_templates import TemplateError
from reflowfy.core.runtime_params import RuntimeParams
from reflowfy.core.exceptions import DestinationError, PermanentDestinationError
from reflowfy.core.exceptions import SourceError
from reflowfy.core.exceptions import StepOutputError, TransformationError


class Outer:
    class InnerError(Exception):
        pass


class CustomError(Exception):
    pass


def _wrapped(inner: BaseException) -> PipelineError:
    try:
        raise inner
    except BaseException as exc:
        try:
            raise PipelineError("fetch failed", original_error=exc) from exc
        except PipelineError as wrapped:
            return wrapped
    raise AssertionError  # pragma: no cover


# ----- which errors are retried -------------------------------------------------------


@pytest.mark.parametrize(
    "error",
    [
        SourceError("es", "es down", None),
        DestinationError("kafka", "broker unavailable"),
        TimeoutError("slow"),
        asyncio.TimeoutError(),
        ConnectionResetError("reset"),
        httpx.ConnectError("refused"),
    ],
)
def test_transient_errors_are_retried_by_default(error: BaseException) -> None:
    assert JobRetryConfig().should_retry(error)


@pytest.mark.parametrize(
    "error",
    [
        RecordValidationError("bad", {0: "x"}, 1),
        StepOutputError("step", "broke its contract"),
        PermanentDestinationError("api", "HTTP 404"),
        KeyError("field"),
        TypeError("bug"),
        ValueError("bug"),
        TemplateError("missing placeholder"),
        RuntimeError("unknown"),  # matches neither list: not retried
    ],
)
def test_bad_data_and_bugs_are_never_retried(error: BaseException) -> None:
    assert not JobRetryConfig().should_retry(error)


def test_a_wrapped_error_is_matched_through_its_cause() -> None:
    config = JobRetryConfig()
    assert config.should_retry(_wrapped(SourceError("es", "es down", None)))
    source_bug = SourceError("es", "bad", None)
    source_bug.__cause__ = KeyError("k")
    assert not config.should_retry(source_bug)


def test_never_retry_wins_over_retry_on() -> None:
    config = JobRetryConfig(retry_on=(CustomError,), never_retry=(CustomError,))
    assert not config.should_retry(CustomError())


def test_a_single_class_is_accepted_for_retry_on() -> None:
    config = JobRetryConfig(retry_on=CustomError, never_retry=())  # type: ignore[arg-type]
    assert config.retry_on == (CustomError,)
    assert config.should_retry(CustomError())
    assert not config.should_retry(SourceError("es", "x", None))


def test_error_chain_follows_original_error_and_stops_on_cycles() -> None:
    inner = ValueError("inner")
    outer = TransformationError("step", "failed")
    outer.original_error = inner  # type: ignore[attr-defined]
    assert error_chain(outer) == [outer, inner]
    a, b = KeyError("a"), KeyError("b")
    a.__cause__, b.__cause__ = b, a
    assert error_chain(a) == [a, b]


def test_error_history_holds_no_url_password() -> None:
    # Masked before the cut: a long message must not keep the first half of a password.
    entry = describe_error(SourceError("pg", "refused postgresql://u:SEKRET1@db/x"))
    assert "SEKRET1" not in entry["message"] and "u:***@db" in entry["message"]


def test_describe_error_keeps_the_type_and_a_short_message() -> None:
    entry = describe_error(SourceError("es", "x" * 500, None))
    assert entry["type"] == "SourceError"
    assert len(entry["message"]) == 200 and entry["message"].endswith("…")
    assert describe_error(KeyError("k")) == {"type": "KeyError", "message": "'k'"}
    assert ERROR_HISTORY_MAX == 5


# ----- backoff ---------------------------------------------------------------------------


def test_backoff_is_exponential_and_capped() -> None:
    config = JobRetryConfig(backoff_seconds=30, multiplier=2, max_backoff_seconds=100)
    assert [config.delay_for(n) for n in (1, 2, 3, 4)] == [30.0, 60.0, 100.0, 100.0]
    assert JobRetryConfig(backoff_seconds=0).delay_for(1) == 0.0


def test_a_server_that_asked_for_longer_is_given_it_up_to_the_cap() -> None:
    config = JobRetryConfig(backoff_seconds=10, max_backoff_seconds=120)
    asked = DestinationError("api", "HTTP 429", retry_after=50)
    assert config.delay_for(1, asked) == 50.0
    assert config.delay_for(1, DestinationError("api", "429", retry_after=999)) == 120.0
    assert config.delay_for(1, DestinationError("api", "429", retry_after=1)) == 10.0
    assert config.delay_for(1, _wrapped(asked)) == 50.0  # found through the wrapper
    assert config.delay_for(1, DestinationError("api", "x")) == 10.0  # retry_after None


# ----- validation -------------------------------------------------------------------------


@pytest.mark.parametrize(
    "kwargs, error",
    [
        ({"max_retries": -1}, ValueError),
        ({"max_retries": 1.5}, TypeError),
        ({"max_retries": True}, TypeError),
        ({"backoff_seconds": -1}, ValueError),
        ({"max_backoff_seconds": -1}, ValueError),
        ({"multiplier": 0.5}, ValueError),
        ({"retry_on": ("SourceError",)}, TypeError),
        ({"never_retry": [KeyError]}, TypeError),
        ({"retry_on": (int,)}, TypeError),
    ],
)
def test_invalid_configs_are_rejected(kwargs: Any, error: type) -> None:
    with pytest.raises(error):
        JobRetryConfig(**kwargs)


# ----- the job message ---------------------------------------------------------------------


def test_round_trip_through_the_job_message() -> None:
    config = JobRetryConfig(
        max_retries=3,
        backoff_seconds=5,
        multiplier=3,
        max_backoff_seconds=60,
        retry_on=(SourceError, Outer.InnerError, CustomError),
        never_retry=(KeyError,),
    )
    data = config.to_dict()
    assert data["retry_on"][0] == "reflowfy.core.exceptions.SourceError"
    assert data["never_retry"] == ["builtins.KeyError"]
    payload = {"metadata": {"job_retry": data}}
    assert JobRetryConfig.from_payload(payload) == config


def test_an_exception_class_the_worker_cannot_import_is_left_out() -> None:
    data = JobRetryConfig().to_dict()
    data["retry_on"] = [
        "no_such_module.Error",
        "reflowfy.core.exceptions.NoSuchError",
        "reflowfy.core.exceptions.SourceError",
        "reflowfy.core.exceptions.pipeline_step",  # not an exception class
        "Plain",
    ]
    config = JobRetryConfig.from_dict(data)
    assert config.retry_on == (SourceError,)


def test_load_type_walks_nested_classes() -> None:
    assert _load_type(f"{__name__}.Outer.InnerError") is Outer.InnerError
    assert _load_type(f"{__name__}.Outer.Missing") is None


def test_no_config_in_the_message_means_no_retries() -> None:
    assert JobRetryConfig.from_payload({}) is None
    assert JobRetryConfig.from_payload({"metadata": None}) is None
    assert JobRetryConfig.from_payload({"metadata": {"job_retry": None}}) is None
    assert JobRetryConfig.from_payload({"metadata": ["x"]}) is None


def test_from_dict_defaults() -> None:
    config = JobRetryConfig.from_dict({})
    assert (config.max_retries, config.backoff_seconds, config.multiplier) == (2, 30.0, 2.0)
    assert config.retry_on == () and config.never_retry == ()


# ----- on the pipeline -----------------------------------------------------------------------


class _PlainPipeline(AbstractPipeline[RuntimeParams]):
    name = "job_retry_plain_pipeline"

    def define_source(self, runtime_params: Any) -> Any:
        return []

    def define_transformations(self, records: Any, runtime_params: Any) -> Any:
        return []

    def define_destination(self, records: Any, runtime_params: Any) -> Any:
        return None


class _RetryingPipeline(_PlainPipeline):
    name = "job_retry_attr_pipeline"
    job_retry = JobRetryConfig(max_retries=1)


def test_the_pipeline_attribute_is_opt_in_and_reported() -> None:
    assert _PlainPipeline().job_retry is None
    assert _PlainPipeline().to_dict()["job_retry"] is None
    retrying = _RetryingPipeline()
    assert retrying.to_dict()["job_retry"]["max_retries"] == 1


def test_job_retry_can_be_given_to_init() -> None:
    config = JobRetryConfig(max_retries=4)
    assert _PlainPipeline(job_retry=config).job_retry is config


def test_a_job_retry_that_is_not_a_config_is_rejected() -> None:
    with pytest.raises(TypeError, match="job_retry must be a JobRetryConfig"):
        _PlainPipeline(job_retry={"max_retries": 2})  # type: ignore[arg-type]


def test_default_hooks_do_nothing() -> None:
    pipeline = _PlainPipeline()
    assert pipeline.on_execution_complete(None, {}) is None  # type: ignore[arg-type]
    assert pipeline.on_execution_failed(None, {}) is None  # type: ignore[arg-type]
    assert pipeline.on_execution_cancelled(None, {}) is None  # type: ignore[arg-type]


class TestRetryOnNamesAClassTheDefaultsNeverRetry:
    """``retry_on=(KeyError,)`` used to do nothing: the default never_retry won."""

    def test_job_retry_retries_what_retry_on_names(self):
        from reflowfy.core.job_retry import JobRetryConfig

        config = JobRetryConfig(retry_on=(KeyError,))
        assert config.should_retry(KeyError("x"))
        assert not config.should_retry(TypeError("x"))  # the rest of the defaults hold
        assert not config.should_retry(PermanentDestinationError("api", "HTTP 404"))

    def test_an_explicit_never_retry_still_wins(self):
        from reflowfy.core.job_retry import JobRetryConfig

        config = JobRetryConfig(retry_on=(KeyError,), never_retry=(KeyError,))
        assert not config.should_retry(KeyError("x"))

    def test_a_subclass_of_what_retry_on_names_is_not_freed(self):
        from reflowfy.core.job_retry import JobRetryConfig

        config = JobRetryConfig(retry_on=(DestinationError,))
        assert config.should_retry(DestinationError("api", "HTTP 503"))
        assert not config.should_retry(PermanentDestinationError("api", "HTTP 404"))

    def test_the_round_trip_keeps_it(self):
        from reflowfy.core.job_retry import JobRetryConfig

        config = JobRetryConfig.from_dict(JobRetryConfig(retry_on=(KeyError,)).to_dict())
        assert config.should_retry(KeyError("x"))

    def test_step_retry_retries_what_retry_on_names(self):
        from reflowfy.core.retry import RetryConfig, step_defaults

        assert RetryConfig(retry_on=(KeyError,)).should_retry(KeyError("x"), step_defaults())
        assert not RetryConfig(retry_on=(KeyError,), never_retry=(KeyError,)).should_retry(
            KeyError("x"), step_defaults()
        )
        assert not RetryConfig().should_retry(KeyError("x"), step_defaults())


def test_the_job_message_names_each_exception_class_once() -> None:
    # asyncio.TimeoutError is TimeoutError since 3.11: it was listed twice.
    data = JobRetryConfig().to_dict()
    assert len(data["retry_on"]) == len(set(data["retry_on"]))
    assert data["retry_on"].count("builtins.TimeoutError") == 1


def test_why_an_error_is_not_retried_names_the_rule():
    """The log said "error is not retried" for both rules."""
    config = JobRetryConfig()
    assert config.why_not_retried(KeyError("k")) == "KeyError is in never_retry"
    assert (
        config.why_not_retried(PermanentDestinationError("api", "HTTP 404"))
        == "PermanentDestinationError is in never_retry"
    )

    class Unlisted(Exception):
        pass

    assert config.why_not_retried(Unlisted()) == "none of Unlisted is in retry_on"

    class Bad(ValueError):
        pass

    assert config.why_not_retried(Bad()) == "Bad, a ValueError, is in never_retry"


def _cycle() -> PipelineError:
    a = PipelineError("a")
    a.original_error = PipelineError("b", a)
    return a


@pytest.mark.parametrize(
    "error, counted_as",
    [
        # A step's ValueError was counted as TransformationError; a source's 503 inside
        # a per-record step's TransformationError the same.
        (TransformationError("s", "m", original_error=ValueError()), "ValueError"),
        (
            PipelineError("x", TransformationError("s", "m", SourceError("api", "503", None))),
            "SourceError",
        ),
        (TransformationError("s", "m"), "TransformationError"),  # nothing wrapped
        (StepOutputError("s", "m", original_error=ValueError()), "StepOutputError"),
        (_cycle(), "PipelineError"),  # a cycle of wrappers ends
    ],
)
def test_a_failed_job_is_counted_under_what_its_wrappers_hold(error: Any, counted_as: str):
    from reflowfy.core.exceptions import failure_type

    assert failure_type(error) == counted_as
    assert describe_error(error)["type"] == counted_as


def test_a_per_record_destination_failure_is_counted_under_its_function_error():
    from reflowfy.core.exceptions import failure_type
    from reflowfy.destinations.record import RecordDestinationError

    assert failure_type(RecordDestinationError("route failed", KeyError("region"))) == "KeyError"


def test_a_source_error_needs_no_original_error():
    error = SourceError("api", "HTTP 500")
    assert str(error) == "Source 'api' error: HTTP 500" and error.original_error is None
    assert JobRetryConfig(max_retries=1).should_retry(error)
