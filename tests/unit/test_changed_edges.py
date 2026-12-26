"""Edge cases of the user-testing fixes that no other test reaches."""

import io
from typing import Any, Dict, Generic, List, Optional, TypeVar, cast

import httpx
from rich.console import Console
from typing_extensions import TypedDict

from reflowfy.core.kafka_settings import KafkaSettings
from reflowfy.cli.commands import preview_report
from reflowfy.cli.commands.preview_report import TestOptions, render_failure
from reflowfy.core.record_validation import _type_arguments, find_invalid_records
from reflowfy.destinations.base import BaseDestination
from reflowfy.destinations.api import origin
from reflowfy.destinations.fan_out import fan_out
from reflowfy.core.record_templates import json_problem as _json_problem
from reflowfy.destinations.record import RecordDestinationError
from reflowfy.execution.distributed_executor import _rejection
from reflowfy.reflow_manager.dispatcher import KafkaDispatcher
from reflowfy.reflow_manager.lifecycle import _chained_depth
from reflowfy.reflow_manager.redaction import _redact_stats
from reflowfy.sources.sql import _from_takes_a_value

T = TypeVar("T")


def test_a_route_failure_with_no_cause_shows_no_caused_by(monkeypatch: Any) -> None:
    out = io.StringIO()
    monkeypatch.setattr(preview_report, "console", Console(file=out, width=200))
    render_failure(RecordDestinationError("by_region: record 1 of 2 raised"), TestOptions())
    text = out.getvalue()
    assert "Destination route failed" in text
    assert "caused by" not in text


class _Box(TypedDict, Generic[T]):
    items: List[T]


class _IntBox(_Box[int]):
    pass


def test_a_generic_field_of_a_typeddict_gets_its_type_filled_in() -> None:
    # items: List[T] became List[int]: a str item is refused.
    invalid = find_invalid_records(_IntBox, [{"items": [1]}, {"items": ["x"]}])
    assert list(invalid) == [1]


def test_a_base_whose_arguments_do_not_match_its_parameters_gives_none() -> None:
    class Odd:
        __orig_bases__ = (Dict[str, int],)  # dict has no __parameters__

    assert _type_arguments(Odd) == {}


def test_an_unparseable_url_shows_as_invalid() -> None:
    assert origin("http://[::1/path") == "(invalid URL)"


def test_a_json_error_that_names_no_type_is_reported_by_its_class() -> None:
    assert _json_problem(ValueError("Circular reference detected")) == "ValueError"


def test_checking_records_no_one_routed_checks_nothing() -> None:
    fan_out(_Sink({"name": "a"})).check_messages([{"id": 1}])  # nothing routed: none asked


def test_a_rejection_is_read_only_from_an_http_status_error() -> None:
    assert _rejection(ValueError("not an HTTP error")) is None
    request = httpx.Request("POST", "http://manager/run")
    response = httpx.Response(422, json={"detail": "bad params"}, request=request)
    error = httpx.HTTPStatusError("422", request=request, response=response)
    assert _rejection(error) == "bad params"


async def test_discarding_with_no_producer_does_nothing() -> None:
    dispatcher = KafkaDispatcher(
        KafkaSettings(bootstrap_servers="localhost:9092", topic="reflow.jobs"),
        rate_limiter=cast(Any, None),
    )
    await dispatcher._discard_producer()
    assert dispatcher._producer is None


def test_a_run_with_no_parent_is_at_depth_zero() -> None:
    assert _chained_depth(cast(Any, None), "p", None) == 0  # the database is not asked


def test_stats_without_an_error_text_or_history_list_are_left_as_they_are() -> None:
    stats = {"error": None, "error_history": "not a list", "records_input": 3}
    assert _redact_stats(stats) == stats


def test_from_inside_a_function_with_nested_parentheses_takes_a_value() -> None:
    assert _from_takes_a_value("SELECT SUBSTRING(lower(name) FROM")
    assert not _from_takes_a_value("SELECT (a) + b FROM")


class _Sink(BaseDestination):
    async def send(self, records: List[Any], metadata: Optional[Dict[str, Any]] = None) -> None:
        raise AssertionError("not sent")

    async def health_check(self) -> bool:
        return True
