"""Faults of the 2026-12-23 bug hunt in the sources, destinations and steps, one test each.

Map: ``docs/features/service-faults.toml``.
"""

import asyncio
import enum
import io
import json
import logging
import random
import subprocess
import sys
from typing import Any, Dict, List, Optional
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest
from botocore.exceptions import ClientError
from elastic_transport import ConnectionError as ElasticConnectionError
from sqlalchemy import create_engine, text
from sqlalchemy.dialects import postgresql

from reflowfy import (
    SkipJob,
    SkipRecord,
    api_destination,
    elastic_source,
    id_based_api_source,
    kafka_destination,
    s3_source,
    sql_source,
    transformation,
)
from reflowfy.core.exceptions import (
    PermanentDestinationError,
    SourceError,
)
from reflowfy.core.record_templates import TemplateError
from reflowfy.core.serialization import to_json_safe
from reflowfy.execution.transformation_runner import find_culprit_record
from reflowfy.http_auth import build_auth_headers
from reflowfy.sources import sql as sql_module
from reflowfy.sources.base import SourceContractError
from reflowfy.sources.sql import render_sql_template, strip_trailing_semicolon
from reflowfy.worker.job_stats import destination_type, merge_parked_stats


def _events(caplog: pytest.LogCaptureFixture) -> List[Any]:
    return [getattr(record, "event", None) for record in caplog.records]


# ----- records as JSON ------------------------------------------------------------------


class Colour(enum.Enum):
    RED = "red"


class Level(int, enum.Enum):
    LOW = 1


def test_an_enum_is_its_value_and_a_set_a_list_in_one_order():
    assert to_json_safe({"c": Colour.RED, "l": Level.LOW, "s": {3, 1, 2}}) == {
        "c": "red",
        "l": 1,
        "s": [1, 2, 3],
    }
    assert to_json_safe(frozenset({"b", ("a", 1), Colour.RED})) == ["b", "red", ["a", 1]]


def test_a_set_is_the_same_in_every_process():
    code = (
        "from reflowfy.core.serialization import to_json_safe as j;"
        "print(j({'pear', 'fig', 'plum', 'kiwi'}))"
    )
    answers = {
        subprocess.check_output(
            [sys.executable, "-c", code], env={"PYTHONHASHSEED": seed} | _python_path()
        )
        for seed in ("1", "2", "3")
    }
    assert len(answers) == 1


def _python_path() -> Dict[str, str]:
    import os

    return {"PYTHONPATH": os.pathsep.join(filter(None, sys.path))}


# ----- SQL ------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "literal",
    ['{"active":true}', "a:b:c", "10:30:00", "::", ":x", "C:\\dir", "it''s :x"],
)
def test_a_colon_in_a_literal_is_text(literal: str):
    source = sql_source("sqlite://", f"SELECT '{literal}' AS v, {{{{ n }}}} AS n -- a :note\n")
    rows = source.fetch({"n": 5})
    assert rows[0]["data"] == {"v": literal.replace("''", "'"), "n": 5}


def test_a_colon_escaped_by_hand_is_left_alone():
    source = sql_source("sqlite://", r"""SELECT '{"a"\:true}' AS v""")
    assert source.fetch({})[0]["data"] == {"v": '{"a":true}'}


def test_a_name_of_the_sources_own_params_is_bound_in_a_literal_too():
    """``interval ':n days'``, as it always was; ``:no`` beside it is text."""
    sql, _ = render_sql_template("SELECT ':n days', ':no', '1:n0'", {}, {"n": 5})
    assert sql == "SELECT ':n days', '\\:no', '1\\:n0'"


def _as_sent(sql: str) -> str:
    """What PostgreSQL's driver gets for ``sql`` (its binds as ``%(name)s``)."""
    placed, _ = render_sql_template(sql, {}, {"n": 5})
    return str(text(placed).compile(dialect=postgresql.dialect()))


@pytest.mark.parametrize(
    "query",
    [
        "SELECT $$a:b$$::text",
        "SELECT $t$12:30$t$::time",
        "SELECT $$ :b$$::text, ':no'::text",
        "SELECT $$x$$ /* :a$ */ :: text",
    ],
)
def test_a_colon_in_a_dollar_quoted_string_before_a_cast_is_text(query: str):
    assert _as_sent(query).replace("$ ::", "$::") == query


def test_no_query_is_sent_with_the_backslash_of_an_escape():
    """Queries put together at random: the text sent is the text written."""
    chance = random.Random(7)
    pieces = [":", "::", ":n", ":x", "a", "n", "$", " ", "1:2", "$t$", "$$", "text", "_", "\n"]
    for _ in range(4000):
        query = "SELECT 1"
        for _ in range(chance.randint(1, 4)):
            start, end = chance.choice([("'", "'"), ('"', '"'), ("$$", "$$"), ("/*", "*/")])
            inside = "".join(chance.choices(pieces, k=chance.randint(0, 6))).replace("$$", "")
            if start == "$$" and inside.endswith("$"):
                continue
            query += (
                " " + start + inside + end + chance.choice(["", "::text", " ", ", :n ", ":: a"])
            )
        assert "\\" not in _as_sent(query), query


@pytest.mark.parametrize("literal", ["a::n", "x:y:n", ":n:", "a:n", ":n:n", ":n$", "::n :no"])
def test_a_name_of_params_is_text_where_no_bind_can_be(literal: str):
    """``'order::status'`` beside ``params={"status": …}`` reached the database with a
    backslash, and matched nothing."""
    source = sql_source("sqlite://", f"SELECT '{literal}' AS v, :n AS n", params={"n": 5})
    assert source.fetch({})[0]["data"] == {"v": literal, "n": 5}


def test_a_list_named_in_a_comment_only_is_left_out():
    """A filter commented out: "doesn't define a bound parameter named 'ids'"."""
    query = "SELECT 1 AS n\n-- WHERE id IN :ids"
    source = sql_source("sqlite://", query, params={"ids": [1]})
    assert source.fetch({}) == [{"data": {"n": 1}}]


def test_a_colon_in_a_quoted_name_or_a_comment_is_text():
    source = sql_source("sqlite://", 'SELECT 1 AS "a:b" /* see :this */')
    assert source.fetch({})[0]["data"] == {"a:b": 1}


def test_a_refused_literal_is_shown_as_it_was_written():
    with pytest.raises(sql_module.SqlTemplateError, match=r"literal 'a:\{\{ … \}\}'"):
        render_sql_template("SELECT 'a:{{ x }}'", {"x": "secret"})


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("SELECT 1; /* the end */", "SELECT 1"),
        ("SELECT 1; -- don't; stop", "SELECT 1"),
        ("SELECT 1; /* a\n; b */ -- c\n", "SELECT 1"),
        ("SELECT ';' /* ; */", "SELECT ';' /* ; */"),
        ("SELECT $$;$$ -- ;", "SELECT $$;$$ -- ;"),
        ('SELECT 1 AS ";"', 'SELECT 1 AS ";"'),
        ("  ", ""),
    ],
)
def test_a_comment_after_the_semicolon_goes_with_it(sql: str, expected: str):
    assert strip_trailing_semicolon(sql) == expected


def test_a_query_ending_in_a_comment_is_planned(tmp_path: Any):
    url = f"sqlite:///{tmp_path}/t.db"
    with create_engine(url).begin() as db:
        db.execute(text("CREATE TABLE t (id INTEGER, v TEXT)"))
        db.execute(text("INSERT INTO t VALUES (1, 'a:b'), (2, 'c')"))
    source = sql_source(
        url, "SELECT * FROM t WHERE v = 'a:b'; /* it's; done */", id_column="id", batch_size=1
    )
    rows = [row["data"] for job in source.split({}) for row in job.fetch({})]
    assert rows == [{"id": 1, "v": "a:b"}]


def test_two_columns_of_one_name_are_told_once(caplog: pytest.LogCaptureFixture, monkeypatch: Any):
    monkeypatch.setattr(sql_module, "_DUPLICATES_WARNED", set())
    source = sql_source("sqlite://", "SELECT 1 AS n, 2 AS m, 3 AS n")
    with caplog.at_level(logging.WARNING):
        assert source.fetch({})[0]["data"] == {"n": 3, "m": 2}
        source.fetch({})
    assert _events(caplog).count("sql_duplicate_columns") == 1
    assert "named n" in caplog.text


# ----- API source -----------------------------------------------------------------------


def _answers(monkeypatch: Any, answers: Dict[str, httpx.Response]) -> None:
    transport = httpx.MockTransport(lambda request: answers[request.url.path])
    client = httpx.Client

    def build(**settings: Any) -> httpx.Client:
        return client(**settings, transport=transport)

    monkeypatch.setattr("reflowfy.sources.api.httpx.Client", build)


def test_every_answer_is_one_record_and_only_a_404_is_none(
    monkeypatch: Any, caplog: pytest.LogCaptureFixture
):
    bodies = ["{}", "[]", "0", "null", '{"a": 1}']
    answers = {f"/{n}": httpx.Response(200, text=body) for n, body in enumerate(bodies)}
    answers["/9"] = httpx.Response(404)
    _answers(monkeypatch, answers)
    source = id_based_api_source("http://x", "/{id}", ids=[0, 1, 2, 3, 9, 4])
    with caplog.at_level(logging.INFO):
        records = source.fetch({})
    assert [r["data"] for r in records] == [{}, [], 0, None, {"a": 1}]
    assert "1 of 6 id(s) not found" in caplog.text


def test_an_answer_that_is_not_json_names_the_id_not_the_body(monkeypatch: Any):
    page = httpx.Response(200, text="<html>secret</html>", headers={"content-type": "text/html"})
    _answers(monkeypatch, {"/7": page, "/all": page})
    with pytest.raises(SourceContractError, match="for id 7 is not JSON: HTTP 200") as error:
        id_based_api_source("http://x", "/{id}", ids=[7]).fetch({})
    assert "secret" not in str(error.value)
    with pytest.raises(SourceContractError, match="the answer is not JSON"):
        id_based_api_source("http://x", "/all").fetch({})


@pytest.mark.parametrize("batch_size", [0, -1, True])
def test_a_batch_size_that_plans_nothing_is_refused(batch_size: int):
    with pytest.raises(ValueError, match="batch_size must be an int >= 1"):
        id_based_api_source("http://x", "/{id}", ids=[1], batch_size=batch_size)


# ----- S3 -------------------------------------------------------------------------------


def _s3(monkeypatch: Any, client: MagicMock) -> Any:
    source = s3_source("b", "p/", content_type="csv")
    monkeypatch.setattr(type(source), "_get_client", lambda self: client)
    return source


def test_a_csv_column_of_the_extras_name_keeps_its_own(
    monkeypatch: Any, caplog: pytest.LogCaptureFixture
):
    client = MagicMock()
    client.get_object.side_effect = lambda **_: {"Body": io.BytesIO(b"a,_extra\n1,2,3\n5,6\n")}
    source = _s3(monkeypatch, client)
    with caplog.at_level(logging.WARNING):
        rows = source._read_object_content(client, source.config, "p/x.csv")
    assert rows == [{"a": "1", "_extra": "2", "__extra": ["3"]}, {"a": "5", "_extra": "6"}]
    [record] = [r for r in caplog.records if getattr(r, "event", "") == "s3_csv_extra_fields"]
    assert record.getMessage().count("1") >= 1 and "__extra" in record.getMessage()


def test_a_csv_row_longer_than_the_header_keeps_a_text_key(
    monkeypatch: Any, caplog: pytest.LogCaptureFixture
):
    client = MagicMock()
    client.get_object.side_effect = lambda **_: {"Body": io.BytesIO(b"a,b\n1,2,3,4\n5,6\n")}
    source = _s3(monkeypatch, client)
    with caplog.at_level(logging.WARNING):
        rows = source._read_object_content(client, source.config, "p/x.csv")
    assert rows == [{"a": "1", "b": "2", "_extra": ["3", "4"]}, {"a": "5", "b": "6"}]
    assert _events(caplog) == ["s3_csv_extra_fields"]
    assert json.dumps(rows, sort_keys=True)


def test_a_missing_bucket_at_planning_is_a_source_error(monkeypatch: Any):
    client = MagicMock()
    client.get_paginator.return_value.paginate.side_effect = ClientError(
        {"Error": {"Code": "NoSuchBucket", "Message": "no"}}, "ListObjectsV2"
    )
    with pytest.raises(SourceError, match="Failed to plan jobs"):
        list(_s3(monkeypatch, client).split({}))


# ----- Elasticsearch --------------------------------------------------------------------


@pytest.mark.parametrize("window", [None, "pit", "search_after", "composite"])
def test_a_dropped_connection_is_a_source_error(monkeypatch: Any, window: Optional[str]):
    """``elastic_transport.ConnectionError`` is neither, so nothing retried it."""
    client = MagicMock()
    dropped = ElasticConnectionError("Connection was dropped")
    client.search.side_effect = dropped
    client.open_point_in_time.side_effect = dropped
    query: Dict[str, Any] = {"query": {"match_all": {}}}
    if window == "composite":
        query = {
            "size": 0,
            "aggs": {
                "c": {"composite": {"sources": [{"k": {"terms": {"field": "k"}}}], "size": 2}}
            },
        }
    source = elastic_source("http://es:9200", "i", query)
    if window == "pit":
        source.config.update(pit_id="p", slice={"id": 0, "max": 2})
    elif window == "search_after":
        source.config["base_query"]["search_after"] = [1]
        source.config["base_query"]["sort"] = ["n"]
    monkeypatch.setattr(type(source), "_get_client", lambda self: client)
    with pytest.raises(SourceError, match="Failed to fetch data"):
        source.fetch({})


# ----- API destination ------------------------------------------------------------------


async def _sent(dest: Any, records: List[Any], status: int = 200) -> List[httpx.Request]:
    seen: List[httpx.Request] = []

    def answer(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(status)

    new = await dest._open()
    dest._open = AsyncMock(
        return_value=httpx.AsyncClient(headers=new.headers, transport=httpx.MockTransport(answer))
    )
    try:
        await dest.send_with_retry(records)
    finally:
        await dest.close()
        await new.aclose()
    return seen


async def test_after_a_failure_a_request_on_the_wire_is_not_retried():
    both = asyncio.Event()
    seen: List[int] = []

    async def answer(request: httpx.Request) -> httpx.Response:
        n = json.loads(request.content)["n"]
        seen.append(n)
        if n == 1:
            await both.wait()
            return httpx.Response(404)
        both.set()
        await asyncio.sleep(0.2)  # still on the wire when the 404 comes
        return httpx.Response(503, headers={"Retry-After": "30"})

    dest = api_destination("http://x/", per_record=True)
    dest._open = AsyncMock(return_value=httpx.AsyncClient(transport=httpx.MockTransport(answer)))
    async with asyncio.timeout(5) if sys.version_info >= (3, 11) else _nothing():
        with pytest.raises(PermanentDestinationError, match="record 1 of 2: HTTP 404"):
            await dest.send_with_retry([{"n": 1}, {"n": 2}])
    await dest.close()
    assert sorted(seen) == [1, 2]


class _nothing:
    async def __aenter__(self) -> None:
        return None

    async def __aexit__(self, *_: Any) -> None:
        return None


async def test_values_are_written_as_query_text_not_as_python():
    dest = api_destination(
        "http://x/{ok}?t={ok}&n={no}",
        per_record=True,
        params={"q": "is:{ok}", "whole": "{ok}"},
        headers={"X-Ok": "{ok}", "X-No": "{no}"},
    )
    (request,) = await _sent(dest, [{"ok": True, "no": None}])
    assert request.url.path == "/true"
    assert request.url.query == b"t=true&n=&q=is%3Atrue&whole=true"
    assert (request.headers["x-ok"], request.headers["x-no"]) == ("true", "")


@pytest.mark.parametrize(
    "options",
    [
        {"url": "http://x/?l={v}"},
        {"url": "http://x/{v}"},
        {"url": "http://x/", "params": {"q": "is {v}"}},
        {"url": "http://x/", "headers": {"X": "{v}"}},
        {"url": "http://x/", "params_field": "own"},
    ],
)
async def test_a_dict_has_no_text_in_a_url_or_a_header(options: Dict[str, Any]):
    dest = api_destination(per_record=True, **options)
    record = {"v": {"secret": 1}, "own": {"filter": {"secret": 1}}}
    with pytest.raises(ValueError, match="is a dict") as error:
        await dest.send([record])
    assert "secret" not in str(error.value)
    assert (
        isinstance(error.value, TemplateError)
        or "own" in options.values()
        or "params_field" in (options)
    )


async def test_a_redirect_is_not_retried_and_says_so():
    dest = api_destination("http://x/", per_record=True)
    with pytest.raises(PermanentDestinationError, match="HTTP 301 .*the URL redirects"):
        await _sent(dest, [{"n": 1}], status=301)


def test_the_auth_header_replaces_the_same_one_in_another_case():
    given = {"authorization": "old", "x-api-key": "old", "Accept": "a"}
    assert build_auth_headers(given, "bearer", "new") == {
        "x-api-key": "old",
        "Accept": "a",
        "Authorization": "Bearer new",
    }
    assert build_auth_headers(given, "apikey", "new")["X-API-Key"] == "new"
    assert "x-api-key" not in build_auth_headers(given, "apikey", "new")
    assert "authorization" not in build_auth_headers(given, "basic", "u:p")


@pytest.mark.parametrize("headers", [{"X-V": 1}, {1: "v"}])
def test_a_header_that_is_not_text_is_refused_when_built(headers: Any):
    with pytest.raises(TypeError, match="must map str to str"):
        api_destination("http://x/", headers=headers)


# ----- Kafka destination ----------------------------------------------------------------


@pytest.mark.parametrize("codec", ["gzip", "snappy", "lz4", "zstd", None])
async def test_every_documented_codec_works(codec: Any):
    from aiokafka import AIOKafkaProducer

    dest = kafka_destination("k:9092", "t", compression_type=codec)
    producer = AIOKafkaProducer(**dest._producer_kwargs())  # raised for a missing library
    assert producer is not None


# ----- transformations ------------------------------------------------------------------


def test_a_culprit_is_named_only_if_another_record_has_the_key():
    rows = [{"cur": "eu"}, {"cur": "us"}, {"cur": "gbp"}]
    assert find_culprit_record(KeyError("gbp"), rows) == (None, None)  # from a lookup table
    assert find_culprit_record(KeyError("x"), [{"x": 1}, {"y": 1}, {"z": 1}]) == (1, {"y": 1})
    assert find_culprit_record(KeyError("x"), [{"y": 1}, {"x": 1}]) == (0, {"y": 1})
    assert find_culprit_record(KeyError("x"), [{"y": 1}]) == (0, {"y": 1})


@pytest.mark.parametrize("kind", ["sync", "async"])
async def test_skips_before_a_dropped_job_are_kept(kind: str):
    def step(record: Any, runtime_params: Any) -> Any:
        if record["n"] == 1:
            raise SkipRecord("one")
        if record["n"] == 3:
            raise SkipJob("stop")
        return record

    async def async_step(record: Any, runtime_params: Any) -> Any:
        return step(record, runtime_params)

    chosen: Any = step if kind == "sync" else async_step
    made: Any = transformation(f"ut_drop_{kind}", per_record=True)(chosen)
    with pytest.raises(SkipJob) as dropped:
        await made().apply_records([{"n": n} for n in range(5)], {})
    assert dropped.value.step_skip_reasons == {"one": 1}


async def test_a_steps_own_timeout_error_keeps_its_message():
    @transformation("ut_own_timeout", per_record=True, timeout=30)
    async def own(record: Any, runtime_params: Any) -> Any:
        raise TimeoutError("connect to users-api timed out")

    @transformation("ut_step_timeout", per_record=True, timeout=0.01)
    async def slow(record: Any, runtime_params: Any) -> Any:
        await asyncio.sleep(5)

    steps: List[Any] = [own, slow]
    messages: List[str] = []
    for step in steps:
        with pytest.raises(Exception) as error:
            await step().apply_records([{}], {})
        messages.append(str(error.value.__cause__))
    assert messages == ["connect to users-api timed out", "timed out after 0.01s"]


# ----- a parked job's statistics --------------------------------------------------------


def _step(name: str, mode: str, given: int, made: int, **skips: int) -> Dict[str, Any]:
    entry: Dict[str, Any] = {"name": name, "mode": mode, "records_in": given, "records_out": made}
    entry["duration_ms"] = 1.0
    return {**entry, "skip_reasons": skips} if skips else entry


def _delivery(**fields: Any) -> Dict[str, Any]:
    return {"start_time": 0, "end_time": 1, "success": True, "records_output": 5, **fields}


def test_a_lifted_limit_leaves_the_job_counted_as_limited():
    first = _delivery(record_rate_limit=60, record_rate_parks=1)
    assert merge_parked_stats(first, _delivery())["record_rate_limit"] == 60
    assert merge_parked_stats(first, _delivery(record_rate_limit=9))["record_rate_limit"] == 9
    assert "record_rate_limit" not in merge_parked_stats(_delivery(), _delivery())


def test_a_failed_slice_leaves_its_duplicates_and_skips_to_the_retry():
    first = _delivery(records_deduplicated=0, records_skipped=0)
    slice_ = _delivery(
        records_deduplicated=3,
        records_skipped=1,
        record_skip_reasons={"closed": 1},
        steps=[_step("route", "route", 6, 5, closed=1)],
        records_input=6,
    )
    failed = merge_parked_stats(first, {**slice_, "success": False})
    assert (failed["records_deduplicated"], failed["records_skipped"]) == (0, 0)
    assert failed["records_output"] == 5  # the first slice's
    done = merge_parked_stats(failed, slice_)
    assert (done["records_deduplicated"], done["records_skipped"]) == (3, 1)
    assert done["record_skip_reasons"] == {"closed": 1}


@pytest.mark.parametrize("window", [False, True])
def test_a_failed_first_slice_keeps_the_skips_of_what_ran_once(window: bool):
    """The steps ran over the whole job, and so did the route unless it took a window."""
    routed = (4, 3) if window else (10, 9)
    failed = _delivery(
        success=False,
        records_input=12,
        records_deduplicated=2,
        records_skipped=3,
        record_skip_reasons={"late": 2, "closed": 1},
        steps=[_step("s", "sync", 12, 10, late=2), _step("r", "route", *routed, closed=1)],
    )
    kept = merge_parked_stats(None, failed)
    assert kept["records_output"] == kept["records_deduplicated"] == 0
    assert kept["records_skipped"] == (2 if window else 3)
    assert kept["record_skip_reasons"] == ({"late": 2} if window else {"late": 2, "closed": 1})
    assert len(kept["steps"]) == 2


def test_a_failed_first_slice_keeps_the_check_of_the_fetched_records():
    failed = _delivery(
        success=False,
        transformed_per_slice=True,
        records_input=14,
        records_skipped=3,
        record_skip_reasons={"invalid ok": 2, "late": 1},
        steps=[
            _step("record_type", "validate", 14, 12, **{"invalid ok": 2}),
            _step("s", "per_record", 5, 4, late=1),
        ],
    )
    kept = merge_parked_stats(None, failed)
    assert (kept["records_skipped"], kept["record_skip_reasons"]) == (2, {"invalid ok": 2})
    assert [step["name"] for step in kept["steps"]] == ["record_type"]
    lost = merge_parked_stats(kept, _delivery(success=False))  # failed before its slice ran
    assert lost["transformed_per_slice"] is True
    assert lost["records_skipped"] == 2


@pytest.mark.parametrize("success", [True, False])
def test_a_job_that_goes_over_to_whole_adds_its_steps(success: bool):
    first = _delivery(transformed_per_slice=True, steps=[_step("many", "per_record", 5, 5)])
    whole = _delivery(
        success=success, records_skipped=1, steps=[_step("many", "per_record", 7, 21)]
    )
    whole["steps"][0]["skip_reasons"] = {"late": 1}
    whole["record_skip_reasons"] = {"late": 1}
    merged = merge_parked_stats(first, whole)
    assert (merged["steps"][0]["records_in"], merged["steps"][0]["records_out"]) == (12, 26)
    assert merged["records_skipped"] == 1
    assert "transformed_per_slice" not in merged
    after = merge_parked_stats(merged, _delivery(steps=[_step("r", "route", 4, 4)]))
    assert after["steps"] == merged["steps"]


def test_no_destination_has_no_type():
    assert destination_type(None) is None
