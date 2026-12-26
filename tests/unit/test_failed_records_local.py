"""``record_key`` and ``on_error="keep"`` where a pipeline is tried and tested: the name of a
failed record, ``reflowfy test``, ``reflowfy.testing`` and its fixtures."""

import json
from typing import Any, Dict, Iterator, List

import pytest
from typer.testing import CliRunner

from reflowfy import AbstractPipeline, RecordTransformation, console_destination, transformation
from reflowfy.cli.commands import test as test_cmd
from reflowfy.cli.main import app
from reflowfy.core.exceptions import TransformationError
from reflowfy.core.record_steps import record_name
from reflowfy.sources.mock import MockSource
from reflowfy.testing import record_fixture, run_fixture, run_pipeline
from testing_support import isolated_registry

BAD: List[int] = []


@transformation("fl_price", per_record=True, on_error="keep")
def price(record: Any, params: Any) -> Any:
    if record["data"]["id"] in BAD:
        raise ValueError("no price for https://u:hunter2@prices")
    return record


@transformation("fl_rebuild")
def rebuild(records: Any, params: Any) -> Any:
    return [dict(record) for record in records]


@pytest.fixture(autouse=True)
def pipeline(monkeypatch: Any) -> Iterator[None]:
    monkeypatch.setattr(test_cmd.console, "width", 250, raising=False)
    BAD[:] = [2]
    with isolated_registry():

        class Prices(AbstractPipeline[Any]):
            name = "fl_prices"
            record_key = "id"

            def define_source(self, runtime_params: Any) -> Any:
                return MockSource(data=[{"id": i} for i in range(1, 11)], batch_size=10)

            def define_transformations(self, records: Any, runtime_params: Any) -> Any:
                return [price]

            def define_destination(self, records: Any, runtime_params: Any) -> Any:
                return console_destination()

        yield


def _cli(monkeypatch: Any, *args: str) -> Any:
    monkeypatch.setattr(test_cmd, "discover_and_load_pipelines", lambda *a, **k: 0, raising=False)
    return CliRunner().invoke(app, ["test", "fl_prices", "--dry-run", "--no-input", *args])


class TestReflowfyTest:
    def test_names_the_failed_records_and_counts_them(self, monkeypatch: Any) -> None:
        shown = _cli(monkeypatch)
        assert shown.exit_code == 0, shown.output
        assert "set 1 failed record(s) aside" in shown.output
        assert "record 2 (id 2): ValueError" in shown.output
        assert "hunter2" not in shown.output
        assert "1 failed and set aside" in shown.output

    def test_shows_the_first_few_of_many(self, monkeypatch: Any) -> None:
        BAD[:] = range(1, 8)
        shown = _cli(monkeypatch).output
        _, listed = shown.split("set 7 failed record(s) aside")
        assert "(id 5)" in listed and "(id 6)" not in listed
        assert "--json lists them all" in listed

    def test_json_lists_them_all(self, monkeypatch: Any) -> None:
        BAD[:] = range(1, 8)
        report: Dict[str, Any] = json.loads(_cli(monkeypatch, "--json").stdout)
        assert report["records_failed"] == 7
        (batch,) = report["batches"]
        assert [row["record_key"] for row in batch["failed_records"]] == [
            f"id {i}" for i in range(1, 8)
        ]


class TestTestingToolkit:
    def test_a_run_hands_them_over(self) -> None:
        result = run_pipeline("fl_prices")
        assert result.ok
        (kept,) = result.failed_records
        assert (kept.position, kept.record["data"]["id"]) == (1, 2)
        assert kept.error.culprit_key == "id 2"

    def test_a_fixture_fails_when_others_fail(self) -> None:
        fixture = record_fixture("fl_prices")
        run_fixture(fixture)
        BAD[:] = [2, 3]
        with pytest.raises(AssertionError, match=r"failed_records: 1 item\(s\) → 2"):
            run_fixture(fixture)


class TestTheNameOfARecord:
    def test_is_the_first_one_that_has_the_field(self) -> None:
        assert record_name("id", {"other": 1}, {"data": {"id": 7}}) == "id 7"
        assert record_name("id", {"id": ""}, "text", {"id": {"nested": 1}}) is None
        assert record_name(None, {"id": 1}) is None

    def test_a_long_name_is_masked_before_it_is_cut(self) -> None:
        url = "x" * 185 + " db://me:hunter2-and-more@host"
        name = record_name("id", {"id": url}) or ""
        assert "hunter2" not in name and len(name) == len("id ") + 200

    @pytest.mark.parametrize("wrong", ["", 3])
    def test_a_field_name_is_asked_for(self, wrong: Any) -> None:
        with pytest.raises(ValueError, match="record_key must be the name of a field"):

            class Wrong(AbstractPipeline[Any]):
                record_key = wrong

                def define_source(self, runtime_params: Any) -> Any: ...
                def define_transformations(self, records: Any, runtime_params: Any) -> Any: ...
                def define_destination(self, records: Any, runtime_params: Any) -> Any: ...

            Wrong()


async def test_a_step_called_on_its_own_raises_what_it_would_keep() -> None:
    step: RecordTransformation = price()
    with pytest.raises(Exception, match="no price"):
        await step.apply_async([{"data": {"id": 2}}], {})


def test_once_records_are_new_later_steps_cannot_keep_one() -> None:
    from types import SimpleNamespace

    from reflowfy.execution.job_runner import run_job_records
    from reflowfy.sources.static import StaticSource

    pipe = SimpleNamespace(
        name="fl_chain",
        record_key="id",
        define_transformations=lambda records, params: [rebuild, price, rebuild, price],
        define_destination=lambda records, params: console_destination(),
    )
    BAD.clear()
    records = [{"data": {"id": i}} for i in range(3)]
    assert len(run_job_records(StaticSource(records), pipe, {})[1]) == 3
    BAD[:] = [1]
    with pytest.raises(TransformationError, match="made new records"):
        run_job_records(StaticSource(records), pipe, {})
