"""Seen through the ``reflowfy`` command: sources that answer oddly, lookups in steps, and the testing kit in a project's own tests."""

import json
import sys
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import Any, Dict, Iterator

import pytest

from tests.cli.conftest import Project, run
from tests.e2e.cli.conftest import live_env
from tests.e2e.cli.cov_a_data import seed_elasticsearch

PIPELINES = """
import os
from typing import Any, List

import aiohttp
from typing_extensions import Annotated, NotRequired

from reflowfy import AbstractPipeline, RuntimeParams, SkipRecord, console_destination
from reflowfy import elastic_source, id_based_api_source, mock_source, transformation
from reflowfy import AsyncSource, BaseSource
from reflowfy.core.runtime_params import Param


class CliSlopParams(RuntimeParams, total=False):
    path: Annotated[NotRequired[str], Param(default="/list")]


class CliSlopBatch(AbstractPipeline[CliSlopParams]):
    name = "cli_slop_batch"

    def define_source(self, runtime_params: CliSlopParams) -> Any:
        path = runtime_params.get("path", "/list")
        return id_based_api_source(os.environ["ODD_API_URL"], path, method="POST", body=[1])

    def define_transformations(self, records: List[Any], runtime_params: CliSlopParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: CliSlopParams) -> Any:
        return console_destination()


def newest() -> Any:
    query = {"query": {"match_all": {}}, "sort": [{"seq": "desc"}], "size": 1}
    return elastic_source(
        url=os.environ["ELASTICSEARCH_URL"], index="cov_a_docs", base_query=query
    )


class CliSlopSize(CliSlopBatch):
    name = "cli_slop_size"

    def define_source(self, runtime_params: CliSlopParams) -> Any:
        return newest()


class Plain(BaseSource):
    def health_check(self) -> bool:
        return True

    def fetch(self, runtime_params: Any, limit: Any = None) -> Any:
        return [{"n": 1}]


class Users(AsyncSource):
    def health_check(self) -> bool:
        return True

    async def fetch_async(self, runtime_params: Any, limit: Any = None) -> Any:
        async with aiohttp.ClientSession() as session:
            async with session.get(os.environ["ODD_API_URL"] + "/list") as response:
                return await response.json()


@transformation("cli_slop_look_up")
async def look_up(records: List[Any], runtime_params: Any) -> List[Any]:
    users = len(await Users({}).fetch_async(runtime_params))
    async with aiohttp.ClientSession() as session:
        async with session.get(os.environ["ODD_API_URL"] + "/empty") as response:
            nothing = await response.json()
        async with session.get(os.environ["ODD_API_URL"] + "/plain") as response:
            plain = await response.json(content_type="text/plain")
        async with session.get(os.environ["ODD_API_URL"] + "/json-api") as response:
            json_api = await response.json()
    found = {"users": users, "nothing": nothing, "plain": plain, "json_api": json_api}
    return [{**r, **found} for r in records]


class CliSlopLookup(CliSlopBatch):
    name = "cli_slop_lookup"

    def define_source(self, runtime_params: CliSlopParams) -> Any:
        return Plain({})

    def define_transformations(self, records: List[Any], runtime_params: CliSlopParams) -> Any:
        return [look_up]


@transformation("cli_slop_newest")
def read_newest(records: List[Any], runtime_params: Any) -> List[Any]:
    return [{"n": len(newest().fetch(runtime_params))}]


class CliSlopNewest(CliSlopLookup):
    name = "cli_slop_newest"

    def define_transformations(self, records: List[Any], runtime_params: CliSlopParams) -> Any:
        return [read_newest]


@transformation("cli_slop_skip", per_record=True)
def skip_it(record: Any, runtime_params: Any) -> Any:
    raise SkipRecord("[eu] is not wanted")


class CliSlopSkip(CliSlopLookup):
    name = "cli_slop_skip"

    def define_source(self, runtime_params: CliSlopParams) -> Any:
        return mock_source([{"n": 1}])

    def define_transformations(self, records: List[Any], runtime_params: CliSlopParams) -> Any:
        return [skip_it]
"""

PROJECT_TESTS = """
import httpx
import pytest

from reflowfy import transformation
from reflowfy.testing import UnmockedCallError, apply_transformation


@transformation
def calls_out(records, runtime_params):
    return [httpx.get("http://nobody.invalid/x").json()]


def test_a_request_no_mock_answers_is_the_tests_problem():
    with pytest.raises(UnmockedCallError):
        apply_transformation(calls_out(), [{"n": 1}])
"""

ANSWERS: Dict[str, Any] = {
    "/list": ("application/json", b'[{"id": 1}, {"id": 2}]'),
    "/null": ("application/json", b"null"),
    "/text": ("application/json", b'"SEKRET maintenance"'),
    "/empty": ("application/json", b""),
    "/plain": ("text/plain", b"[3]"),
    "/json-api": ("application/vnd.api+json", b"[4]"),
}


@pytest.fixture(scope="module")
def odd_api() -> Iterator[str]:
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            self.rfile.read(int(self.headers.get("content-length") or 0))
            kind, body = ANSWERS[self.path]
            self.send_response(200)
            self.send_header("content-type", kind)
            self.send_header("content-length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        do_POST = do_HEAD = do_GET

        def log_message(self, *args: Any) -> None:
            pass

    server = HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_port}"
    server.shutdown()
    server.server_close()


@pytest.fixture
def cli(project: Project, odd_api: str) -> Any:
    project.write_pipeline("cli_slop", PIPELINES)
    env = {**live_env(), "ODD_API_URL": odd_api}
    return lambda *args: project.cli("test", *args, "--no-input", env=env)


def _flat(result: Any) -> str:
    return " ".join(result.text.split())


def test_a_list_and_nothing_are_answers_and_a_text_is_not(cli: Any) -> None:
    listed = cli("cli_slop_batch")
    assert listed.code == 0, str(listed)
    assert "2" in listed.text
    empty = cli("cli_slop_batch", "-p", "path=/null")
    assert empty.code == 0, str(empty)
    text = cli("cli_slop_batch", "-p", "path=/text")
    assert text.code == 1 and "the response is a JSON str, not a list" in _flat(text), str(text)
    assert "SEKRET" not in text.text, str(text)


@pytest.mark.parametrize("pipeline", ["cli_slop_size", "cli_slop_newest"])
def test_a_size_in_the_query_is_said_to_be_ignored(cli: Any, pipeline: str) -> None:
    """Read as the pipeline's source, and looked up by a step."""
    seed_elasticsearch()
    done = cli(pipeline)
    assert done.code == 0, str(done)
    assert "size in base_query is ignored" in _flat(done), str(done)


def test_a_reason_to_skip_is_shown(cli: Any) -> None:
    skipped = cli("cli_slop_skip")
    assert skipped.code == 0 and "skipped 1: [eu] is not wanted" in _flat(skipped), str(skipped)


def test_a_lookup_is_recorded_and_replayed_as_the_real_client_answers(
    cli: Any, project: Project
) -> None:
    saved = cli("cli_slop_lookup", "--save-fixture", "f.json")
    assert saved.code == 0, str(saved)
    sent = str(json.loads((project.path / "f.json").read_text())["expected"])
    assert "'nothing': None" in sent and "'plain': [3]" in sent, sent
    assert "'users': 2" in sent and "'json_api': [4]" in sent, sent
    replayed = cli("cli_slop_lookup", "--fixture", "f.json")
    assert replayed.code == 0 and "Matches" in replayed.text, str(replayed)

    project.write("tests/test_cli_slop.py", PROJECT_TESTS)
    argv = [sys.executable, "-m", "pytest", "-q", "-p", "reflowfy_pytest"]
    tested = run([*argv, "tests/test_cli_slop.py"], project.path, {**project.env, **live_env()})
    assert tested.code == 0 and "1 passed" in tested.text, str(tested)
