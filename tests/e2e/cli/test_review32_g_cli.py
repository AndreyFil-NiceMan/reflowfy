"""Review 32, part G: what `reflowfy test` prints, the executable in a scaffolded project
sending to the E2E stack's mock API.

- user text is printed as written: brackets in an error message, in the user's line of
  code and in a record of the sample are not read as Rich markup, at the default
  verbosity (only ``-vv``'s traceback kept them);
- a destination's error is shown as the destination wrote it (the record's position),
  not httpx's ``HTTPStatusError`` under it, whose URL is filled from the record;
- a failing ``@destination(per_record=True)``: "Destination route failed", the
  destination's message, then "caused by" and the function's own error; a route with no
  exception under it (the function returned None) has no "caused by" line;
- "Pipelines it starts run at the call…" is said once per command, and only when a
  started pipeline is followed (not for a run that starts nothing, nor with
  ``--no-follow-starts``).

The distributed counterparts: ``tests/e2e_distributed/test_review32_g.py``.
"""

import uuid
from typing import Any, Dict, List

import httpx

from tests.cli.conftest import Project, Result
from tests.e2e.cli.conftest import WEBHOOK, live_env

PIPELINE = """
from typing import Any, Dict, List

from typing_extensions import Annotated, NotRequired, Required

from reflowfy import (
    AbstractPipeline,
    Param,
    PushPipeline,
    RuntimeParams,
    api_destination,
    destination,
    mock_source,
    start_pipeline,
    transformation,
)

BASE = "@WEBHOOK@"
STARTS = ("starts",)


class R32gParams(RuntimeParams, total=False):
    run: Required[str]
    scenario: Annotated[NotRequired[str], Param("What to exercise", default="ok")]


class R32gChildParams(RuntimeParams, total=False):
    run: Required[str]


@transformation
def cli_r32g_step(records: List[Dict[str, Any]], runtime_params: Any) -> List[Any]:
    scenario = runtime_params.get("scenario", "ok")
    if scenario == "brackets":
        raise ValueError("cli_r32g return [records] from apply")
    if scenario in STARTS:
        start_pipeline(
            "cli_r32g_child",
            records=[{"id": record["data"]["id"]} for record in records],
            params={"run": runtime_params["run"] + ".child"},
        )
    return records


@destination(per_record=True)
def cli_r32g_route(record: Dict[str, Any], runtime_params: Dict[str, Any]) -> Any:
    raise ValueError("cli_r32g no region for [eu-west]")


@destination(per_record=True)
def cli_r32g_each(record: Any, runtime_params: Any, *, url: str, method: str) -> Any:
    return api_destination(url=url, method=method)


@destination(per_record=True)
def cli_r32g_route_none(record: Dict[str, Any], runtime_params: Dict[str, Any]) -> Any:
    return None


class R32gCli(AbstractPipeline[R32gParams]):
    name = "cli_r32g"

    def define_source(self, runtime_params: R32gParams) -> Any:
        orders = [{"id": 1, "name": "[bold]cli-r32g[/bold]"}, {"id": 2, "name": "plain"}]
        return mock_source(orders, batch_size=1 if runtime_params.get("scenario") in STARTS else 10)

    def define_transformations(self, records: List[Any], runtime_params: R32gParams) -> Any:
        return [cli_r32g_step]

    def define_destination(self, records: List[Any], runtime_params: R32gParams) -> Any:
        scenario = runtime_params.get("scenario", "ok")
        run = runtime_params["run"]
        if scenario == "api404":
            return cli_r32g_each(url=f"{BASE}/r32g-nowhere/{run}/{{data.id}}", method="POST")
        if scenario == "route_fails":
            return cli_r32g_route
        if scenario == "route_none":
            return cli_r32g_route_none
        return cli_r32g_each(url=f"{BASE}/items/{run}/{{data.id}}", method="PUT")


class R32gChild(PushPipeline[R32gChildParams]):
    name = "cli_r32g_child"

    def define_transformations(self, records: List[Any], runtime_params: R32gChildParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R32gChildParams) -> Any:
        run = runtime_params["run"]
        return cli_r32g_each(url=f"{BASE}/items/{run}/{{id}}", method="PUT")
""".replace("@WEBHOOK@", WEBHOOK)

FOLLOW_NOTE = "Pipelines it starts run at the call;"


def flat(text: str) -> str:
    return " ".join(text.split())


def _test(project: Project, run: str, scenario: str, *args: str) -> Result:
    project.write_pipeline("cli_r32g", PIPELINE)
    return project.cli(
        "test",
        "cli_r32g",
        "--no-input",
        "-p",
        f"run={run}",
        "-p",
        f"scenario={scenario}",
        *args,
        env=live_env(),
    )


def _received(run: str) -> List[str]:
    """The ids the mock API got for ``run``, in arrival order."""
    items: List[Dict[str, Any]] = httpx.get(f"{WEBHOOK}/items/{run}", timeout=10).json()["received"]
    return sorted(item["item_id"] for item in items)


def _run() -> str:
    return f"cli-r32g-{uuid.uuid4().hex[:10]}"


def test_brackets_in_a_message_a_line_and_a_record_print_as_written(project: Project) -> None:
    run = _run()

    failed = _test(project, run, "brackets")
    sent = _test(project, run, "ok")

    assert failed.code == 1, str(failed)
    text = flat(failed.text)
    assert "ValueError: cli_r32g return [records] from apply" in text, str(failed)
    # The "Where" line of the user's code, brackets and all.
    assert 'raise ValueError("cli_r32g return [records] from apply")' in text, str(failed)
    assert "--- full traceback ---" not in failed.text, str(failed)  # not -vv
    assert sent.code == 0, str(sent)
    assert '"name": "[bold]cli-r32g[/bold]"' in flat(sent.out), str(sent)
    assert _received(run) == ["1", "2"]


def test_the_destinations_error_is_shown_not_the_http_librarys(project: Project) -> None:
    run = _run()

    result = _test(project, run, "api404")

    assert result.code == 1, str(result)
    text = flat(result.text)
    assert (
        "PermanentDestinationError: Destination 'api' error: record 1 of 2: HTTP 404 Not Found"
        in text
        or "PermanentDestinationError: Destination 'api' error: record 2 of 2: HTTP 404 Not Found"
        in text
    ), str(result)
    # httpx's error under it names the URL, filled from the record.
    assert "HTTPStatusError" not in text, str(result)
    for order in (1, 2):
        assert f"r32g-nowhere/{run}/{order}" not in text, str(result)


def test_a_failing_route_names_the_destination_then_its_cause(project: Project) -> None:
    result = _test(project, _run(), "route_fails")

    assert result.code == 1, str(result)
    out = flat(result.out)
    header = out.index("❌ Destination route failed")
    error = out.index(
        "RecordDestinationError: record_destination 'cli_r32g_route' failed on record 1 of 2: "
        "ValueError"
    )
    caused = out.index("caused by")
    cause = out.index("ValueError: cli_r32g no region for [eu-west]")  # brackets as written
    assert header < error < caused < cause, out


def test_a_route_with_no_exception_under_it_has_no_caused_by_line(project: Project) -> None:
    result = _test(project, _run(), "route_none")

    assert result.code == 1, str(result)
    out = flat(result.out)
    assert "❌ Destination route failed" in out, str(result)
    assert (
        "RecordDestinationError: record_destination 'cli_r32g_route_none' returned NoneType "
        "for record 1 of 2" in out
    ), str(result)
    assert "caused by" not in out, str(result)


def test_the_follow_note_is_said_once_and_only_when_a_start_is_followed(
    project: Project,
) -> None:
    run = _run()

    plain = _test(project, _run(), "ok", "--dry-run")
    followed = _test(project, run, "starts")
    listed = _test(project, _run(), "starts", "--dry-run", "--no-follow-starts")

    assert plain.code == 0, str(plain)
    assert FOLLOW_NOTE not in flat(plain.text), str(plain)  # it starts nothing
    assert followed.code == 0, str(followed)
    out = flat(followed.text)
    assert out.count("↳ start_pipeline → cli_r32g_child (depth 1, 1 records)") == 2, out
    assert out.count(FOLLOW_NOTE) == 1, out  # two runs followed, said once
    assert listed.code == 0, str(listed)
    assert FOLLOW_NOTE not in flat(listed.text), str(listed)
    assert _received(f"{run}.child") == ["1", "2"]  # the children ran and sent for real
