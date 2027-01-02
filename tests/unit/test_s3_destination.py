"""``s3_destination`` through a real boto3 client, against an S3 server on localhost.

The server keeps what it is PUT, and answers a key or bucket the way a test tells it to.
"""

import csv
import gzip
import io
import json
import logging
import re
import threading
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Dict, Iterator, List, Tuple
from urllib.parse import unquote

import pytest
from botocore.config import Config

from reflowfy.core.delivery import acknowledged_scope, current_delivery, delivering
from reflowfy.core.exceptions import DestinationError, PermanentDestinationError
from reflowfy.core.health import health_reasons
from reflowfy.core.record_rate import record_rate_scope
from reflowfy.core.record_templates import TemplateError
from reflowfy.core.retry import RetryConfig
from reflowfy.core.secrets import SecretRef
from reflowfy.destinations import s3 as s3_module
from reflowfy.destinations.base import BaseDestination, RequestBudget
from reflowfy.destinations.decorators import destination
from reflowfy.destinations.pool import loop_pool_scope
from reflowfy.destinations.s3 import S3Destination, s3_destination
from reflowfy.execution.content_dedup import destination_identity

QUICK = RetryConfig(max_attempts=3, min_wait_seconds=0, max_wait_seconds=0)
# One attempt per call of boto3's own, so a test counts the destination's.
ONE_TRY = Config(retries={"total_max_attempts": 1})


class FakeS3:
    """What the server was sent, and how it is to answer."""

    def __init__(self) -> None:
        self.objects: Dict[str, bytes] = {}
        self.headers: Dict[str, Dict[str, str]] = {}
        self.puts: List[str] = []
        self.heads: List[str] = []
        #: key -> the answers to its first PUTs: (status, S3's error code)
        self.answers: Dict[str, List[Tuple[int, str]]] = {}
        self.head_status = 200
        #: keys whose PUT is answered only once its event is set
        self.held: Dict[str, threading.Event] = {}
        self.url = ""
        self.lock = threading.Lock()


@pytest.fixture
def s3() -> Iterator[FakeS3]:
    fake = FakeS3()

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *args: Any) -> None:
            pass

        def _answer(self, status: int, body: bytes = b"") -> None:
            self.send_response(status)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_HEAD(self) -> None:
            fake.heads.append(self.path)
            self._answer(fake.head_status)

        def do_PUT(self) -> None:
            body = self.rfile.read(int(self.headers["Content-Length"]))
            key = unquote(self.path.split("?")[0]).removeprefix("/bkt/")
            if key in fake.held:
                fake.held[key].wait(30)
            with fake.lock:
                fake.puts.append(key)
                answers = fake.answers.get(key) or []
                status, code = answers.pop(0) if answers else (200, "")
                if status == 200:
                    fake.objects[key] = body
                    fake.headers[key] = {k.lower(): v for k, v in self.headers.items()}
            error = f"<Error><Code>{code}</Code><Message>about {key}</Message></Error>"
            self._answer(status, b"" if status == 200 else error.encode())

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    fake.url = f"http://127.0.0.1:{server.server_port}"
    thread = threading.Thread(target=lambda: server.serve_forever(poll_interval=0.01))
    thread.start()
    yield fake
    server.shutdown()
    thread.join()
    server.server_close()


def make(s3: FakeS3, **kw: Any) -> S3Destination:
    settings: Dict[str, Any] = {
        "endpoint_url": s3.url,
        "aws_access_key_id": "id",
        "aws_secret_access_key": SecretRef("S3_SECRET", "not-a-secret"),
        "retry_config": QUICK,
        "config": ONE_TRY,
        **kw,
    }
    return s3_destination("bkt", **settings)


async def write(
    dest: BaseDestination, records: List[Any], job: str = "job-1", position: int = 0
) -> None:
    try:
        with delivering(job, position):
            await dest.send_with_retry(records)
    finally:
        await dest.close()


ROWS = [{"id": 1, "name": "é\nb"}, {"id": 2, "name": None}]


class TestJobObject:
    async def test_a_job_is_one_json_array(self, s3: FakeS3) -> None:
        await write(make(s3, prefix="orders"), ROWS)

        [(key, body)] = s3.objects.items()
        assert key.startswith("orders/job-1-") and key.endswith(".json")
        assert json.loads(body) == ROWS
        assert s3.headers[key]["content-type"] == "application/json"

    async def test_jsonl_is_a_record_per_line(self, s3: FakeS3) -> None:
        await write(make(s3, content_type="jsonl"), ROWS)

        [(key, body)] = s3.objects.items()
        assert key.startswith("job-1-") and key.endswith(".jsonl")
        assert [json.loads(line) for line in body.decode().splitlines()] == ROWS

    async def test_csv_has_every_records_columns(self, s3: FakeS3) -> None:
        records = [{"id": 1, "tags": ["a", "b"]}, {"id": 2, "name": "x,y", "ok": True}]
        await write(make(s3, content_type="csv"), records)

        [body] = s3.objects.values()
        rows = list(csv.DictReader(io.StringIO(body.decode())))
        assert rows == [
            {"id": "1", "tags": '["a","b"]', "name": "", "ok": ""},
            {"id": "2", "tags": "", "name": "x,y", "ok": "True"},
        ]

    async def test_a_placeholder_splits_the_job_by_prefix(self, s3: FakeS3) -> None:
        records = [{"id": n, "data": {"region": "eu" if n % 2 else "us"}} for n in range(6)]
        await write(make(s3, prefix="r={data.region}/", content_type="jsonl"), records)

        found = {
            key.split("/")[0]: [json.loads(line)["id"] for line in body.splitlines()]
            for key, body in s3.objects.items()
        }
        assert found == {"r=eu": [1, 3, 5], "r=us": [0, 2, 4]}

    async def test_body_field_and_gzip(self, s3: FakeS3) -> None:
        records = [{"data": {"id": 1}, "extra": 1}, {"other": 2}]
        await write(make(s3, body_field="data", compression_type="gzip"), records)

        [(key, body)] = s3.objects.items()
        assert key.endswith(".json.gz")
        assert json.loads(gzip.decompress(body)) == [{"id": 1}, {"other": 2}]
        assert s3.headers[key]["content-type"] == "application/gzip"

    async def test_the_same_job_again_replaces_its_object(self, s3: FakeS3) -> None:
        for _ in range(2):
            await write(make(s3), ROWS)
        assert len(s3.puts) == 2 and len(s3.objects) == 1

    async def test_no_send_replaces_an_object_with_other_records(self, s3: FakeS3) -> None:
        await write(make(s3), ROWS)
        await write(make(s3), ROWS[:1])  # a retry that leaves out records already sent
        await write(make(s3), ROWS, job="job-2")  # equal records, another job
        await write(make(s3), ROWS, position=2)  # an equal slice of the same, parked job
        assert current_delivery() is None
        await make(s3).send(ROWS)  # outside a job
        assert len(s3.objects) == 5

    async def test_no_records_write_nothing(self, s3: FakeS3) -> None:
        await make(s3).send([])
        assert s3.puts == []

    async def test_extra_args_reach_s3(self, s3: FakeS3) -> None:
        dest = make(s3, extra_args={"StorageClass": "STANDARD_IA", "ContentType": "text/x"})
        await write(dest, ROWS)
        [headers] = s3.headers.values()
        assert headers["x-amz-storage-class"] == "STANDARD_IA"
        assert headers["content-type"] == "text/x"
        assert "STANDARD_IA" not in repr(dest) and "not-a-secret" not in repr(dest)


class TestPerRecord:
    async def test_each_record_is_an_object_at_its_key(self, s3: FakeS3) -> None:
        large = "x" * 70_000
        records = [
            {"id": 1, "body": {"a": 1}},
            {"id": 2, "body": "text"},
            {"id": 3, "body": b"\x00\x01"},
            {"id": "a/4", "body": {"big": large}},
        ]
        await write(make(s3, per_record=True, key="u/{id}", body_field="body"), records)

        assert s3.objects == {
            "u/1": b'{"a":1}',
            "u/2": b"text",
            "u/3": b"\x00\x01",
            "u/a/4": json.dumps({"big": large}, separators=(",", ":")).encode(),
        }
        kinds = {key: headers["content-type"] for key, headers in s3.headers.items()}
        assert kinds == {
            "u/1": "application/json",
            "u/2": "text/plain; charset=utf-8",
            "u/3": "application/octet-stream",
            "u/a/4": "application/json",
        }

    async def test_the_last_of_the_records_with_one_key_is_written(
        self, s3: FakeS3, caplog: pytest.LogCaptureFixture
    ) -> None:
        told: List[Any] = []
        records = [{"id": 1, "v": 1}, {"id": 2, "v": 1}, {"id": 1, "v": 2}]
        with acknowledged_scope(lambda _dest, sent: told.extend(sent)):
            await write(make(s3, per_record=True, key="{id}"), records)

        assert sorted(s3.puts) == ["1", "2"]
        assert json.loads(s3.objects["1"])["v"] == 2
        assert sorted(told, key=str) == sorted(records, key=str)  # the replaced one too
        [line] = [r for r in caplog.records if getattr(r, "event", "") == "s3_key_repeated"]
        assert (getattr(line, "records"), getattr(line, "objects")) == (3, 2)


class TestFailures:
    async def test_a_retry_leaves_out_the_objects_written(self, s3: FakeS3) -> None:
        s3.answers["2"] = [(503, "SlowDown"), (400, "RequestTimeout")]
        told: List[Any] = []
        records = [{"id": n} for n in range(4)]
        dest = make(s3, per_record=True, key="{id}")
        dest.request_budget = RequestBudget(1)
        with acknowledged_scope(lambda _dest, sent: told.extend(r["id"] for r in sent)):
            await write(dest, records)

        assert s3.puts == ["0", "1", "2", "2", "2", "3"]
        assert told == [0, 1, 2, 3]

    async def test_a_failure_lets_the_writes_under_way_finish_and_starts_no_other(
        self, s3: FakeS3, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        s3.answers["0"] = [(403, "AccessDenied")]
        refused = s3.held["1"] = threading.Event()
        real_failure = s3_module._failure

        def failure(*args: Any) -> Any:  # the destination has the refusal: record 1 may end
            refused.set()
            return real_failure(*args)

        monkeypatch.setattr(s3_module, "_failure", failure)
        told: List[Any] = []
        dest = make(s3, per_record=True, key="{id}")
        dest.request_budget = RequestBudget(2)
        with acknowledged_scope(lambda _dest, sent: told.extend(r["id"] for r in sent)):
            with pytest.raises(PermanentDestinationError, match="record 1 of 9: AccessDenied"):
                await write(dest, [{"id": n} for n in range(9)])
        assert sorted(s3.puts) == ["0", "1"] and told == [1]

    async def test_a_refused_request_is_not_retried(self, s3: FakeS3) -> None:
        s3.answers["secret-name"] = [(403, "AccessDenied")] * 3
        dest = make(s3, per_record=True, key="{name}")
        with pytest.raises(PermanentDestinationError) as caught:
            await write(dest, [{"name": "secret-name"}])

        assert s3.puts == ["secret-name"]
        message = str(caught.value)
        assert "could not write record 1 of 1: AccessDenied (HTTP 403)" in message
        assert "secret-name" not in message  # a key can hold a record's value
        assert caught.value.__context__ is None and caught.value.__cause__ is None

    async def test_a_connection_error_is_retryable_and_names_its_type(self, s3: FakeS3) -> None:
        dest = make(s3, endpoint_url="http://127.0.0.1:9", retry_config=RetryConfig(max_attempts=1))
        async with loop_pool_scope():
            with pytest.raises(DestinationError, match="record 1 of 2 and 1 more: Endpoint") as e:
                await write(dest, ROWS)
        assert not isinstance(e.value, PermanentDestinationError)

    @pytest.mark.parametrize(
        "answer, puts", [((307, "TemporaryRedirect"), 2), ((301, "PermanentRedirect"), 1)]
    )
    async def test_only_a_temporary_redirect_is_tried_again(
        self, s3: FakeS3, answer: Tuple[int, str], puts: int
    ) -> None:
        s3.answers["1"] = [answer]
        sending = write(make(s3, per_record=True, key="{id}"), [{"id": 1}])
        if puts == 1:
            with pytest.raises(PermanentDestinationError, match=answer[1]):
                await sending
        else:
            await sending
        assert s3.puts == ["1"] * puts

    async def test_a_request_boto3_refuses_is_permanent(self, s3: FakeS3) -> None:
        with pytest.raises(PermanentDestinationError, match="ParamValidationError"):
            await write(make(s3, extra_args={"Metadata": "not a dict"}), ROWS)

    @pytest.mark.parametrize(
        "settings, records, message",
        [
            ({}, [{"id": 1}, {"id": {1}}], "record 2 of 2 is not JSON serializable: a set"),
            ({"content_type": "csv"}, [{"id": b"x"}], "record 1 of 1 is not CSV serializable"),
            ({"content_type": "csv"}, [{"id": "\ud800"}], "1 of 1 is not CSV serializable"),
            ({"content_type": "csv"}, [{"id": 1}, 7], "record 2 of 2 is a int; a csv row"),
            ({"content_type": "csv"}, [{}, {}], "record 1 of 2 and those written with it have no"),
            (
                {"per_record": True, "key": "{id}"},
                [{"id": 1}, {"id": 2, "at": datetime(2026, 1, 1)}],
                "record 2 of 2 is not JSON serializable: a datetime",
            ),
            ({"prefix": "{region}"}, [{"id": 1}], "no matching field on record 1 of 1"),
            ({"prefix": "{id}"}, [{"id": None}], "is None on record 1 of 1"),
            ({"prefix": "{id}"}, [{"id": ""}], "is empty on record 1 of 1"),
            ({"prefix": "{id}"}, [{"id": "\ud800"}], "cannot be encoded on record 1 of 1"),
            ({"prefix": "{id}"}, [{"id": "é" * 600}], "record 1 of 1 is 12\\d\\d bytes; S3 takes"),
        ],
    )
    async def test_a_record_that_cannot_be_written_fails_before_any_is(
        self, s3: FakeS3, settings: Dict[str, Any], records: List[Any], message: str
    ) -> None:
        dest = make(s3, **settings)
        with pytest.raises(ValueError, match=message):
            await write(dest, records)
        assert s3.puts == []
        with pytest.raises(ValueError, match=message):
            dest.check_messages(records)  # what `reflowfy test --dry-run` asks

    def test_a_missing_field_is_a_template_error(self, s3: FakeS3) -> None:
        with pytest.raises(TemplateError):
            make(s3, prefix="{region}").check_messages([{}])


class TestSettings:
    @pytest.mark.parametrize(
        "settings, message",
        [
            ({"content_type": "parquet"}, "not one of json, jsonl, csv"),
            ({"compression_type": "zstd"}, "must be 'gzip' or None"),
            ({"key": "{id}"}, "needs per_record=True"),
            ({"per_record": True}, "needs key="),
            ({"per_record": True, "key": "same.json"}, "with a {field} placeholder"),
            ({"per_record": True, "key": "{id}", "prefix": "a"}, "not prefix="),
            ({"per_record": True, "key": "{id}", "content_type": "csv"}, "not csv"),
            ({"extra_args": {"Key": "x"}}, "cannot hold Key"),
        ],
    )
    def test_a_setting_that_cannot_work_is_refused(
        self, settings: Dict[str, Any], message: str
    ) -> None:
        with pytest.raises(ValueError, match=re.escape(message)):
            s3_destination("bkt", **settings)

    def test_an_unknown_setting_and_an_empty_bucket_are_refused(self) -> None:
        with pytest.raises(TypeError, match="s3_destination: unknown setting buckett"):
            s3_destination("bkt", buckett="x")
        with pytest.raises(ValueError, match="bucket must be a non-empty str"):
            s3_destination("")

    def test_a_record_rate_limit_does_not_cut_a_jobs_object(self) -> None:
        assert s3_destination("bkt").record_pacing == "batch"
        assert s3_destination("bkt", per_record=True, key="{id}").record_pacing == "slices"

    async def test_a_paced_job_is_still_one_object(self, s3: FakeS3) -> None:
        class Pacer:
            slice_size = 1
            taken: List[int] = []

            async def acquire(self, n: int) -> None:
                self.taken.append(n)

            async def acquire_slice(self, n: int) -> int:
                raise AssertionError("a batch destination takes no slices")

        with record_rate_scope(Pacer()):
            await write(make(s3), ROWS)
        assert Pacer.taken == [2] and len(s3.objects) == 1

    def test_dedup_knows_the_place_and_not_how_it_is_reached(self, s3: FakeS3) -> None:
        base = destination_identity(make(s3))
        same = make(
            s3, aws_access_key_id="rotated", region_name="eu-west-1", config=None, verify=False
        )
        assert destination_identity(same) == base
        assert destination_identity(make(s3, prefix="other")) != base
        other = make(s3, aws_secret_access_key=SecretRef("TENANT_2", "not-a-secret"))
        assert destination_identity(other) != base
        json.dumps(base)

    def test_the_span_names_the_bucket_only(self, s3: FakeS3) -> None:
        assert make(s3, prefix="{id}").span_target() == {"bucket": "bkt"}


class TestClient:
    async def test_jobs_share_a_client_and_other_credentials_do_not(self, s3: FakeS3) -> None:
        async with loop_pool_scope() as pool:
            for _ in range(2):
                # A Config built per job is the same settings, not another client.
                await write(make(s3, config=Config(retries={"total_max_attempts": 1})), ROWS)
            assert len(pool) == 1
            await write(make(s3, aws_access_key_id="other"), ROWS)
            assert len(pool) == 2

    async def test_the_authors_config_wins_over_the_defaults(self, s3: FakeS3) -> None:
        dest = make(s3, config=Config(connect_timeout=3))
        config: Any = (await dest._connection()).meta.config
        assert (config.connect_timeout, config.max_pool_connections) == (3, 32)
        await dest.close()
        await dest.close()  # idempotent

    async def test_without_a_config_the_defaults_apply(self, s3: FakeS3) -> None:
        dest = s3_destination("bkt", endpoint_url=s3.url)
        config: Any = (await dest._connection()).meta.config
        assert config.connect_timeout == 10
        await dest.close()

    async def test_routed_per_record_one_object_per_place(self, s3: FakeS3) -> None:
        @destination(per_record=True, name="s3_by_region")
        def by_region(record: Any, params: Any) -> S3Destination:
            return make(s3, prefix=record["region"])

        router = by_region()
        await write(router, [{"id": n, "region": "eu" if n < 3 else "us"} for n in range(5)])
        assert sorted(len(json.loads(body)) for body in s3.objects.values()) == [2, 3]

    @pytest.mark.parametrize(
        "per_tenant",
        [
            lambda t: {"extra_args": {"Tagging": f"tenant={t}"}},
            lambda t: {"aws_access_key_id": t},
            lambda t: {"retry_config": RetryConfig(max_attempts=2 if t == "a" else 3)},
        ],
    )
    async def test_equal_content_with_other_settings_is_another_object(
        self, s3: FakeS3, per_tenant: Any
    ) -> None:
        @destination(per_record=True, name="s3_by_tenant")
        def by_tenant(record: Any, params: Any) -> S3Destination:
            return make(s3, body_field="data", **per_tenant(record["tenant"]))

        records = [{"tenant": t, "data": {"id": 1}} for t in "ab"]
        for _ in range(2):  # run again, they replace themselves
            await write(by_tenant(), records)
        assert len(s3.objects) == 2


class TestHealth:
    @pytest.mark.parametrize("status, healthy", [(200, True), (403, True), (404, False)])
    async def test_the_bucket_answers(
        self, s3: FakeS3, status: int, healthy: bool, caplog: pytest.LogCaptureFixture
    ) -> None:
        s3.head_status = status
        dest = make(s3)
        with health_reasons() as reasons, caplog.at_level(logging.DEBUG, logger="reflowfy"):
            assert await dest.health_check() is healthy
        events = [getattr(r, "event", "") for r in caplog.records]
        assert ("s3_bucket_probe_forbidden" in events) is (status == 403)
        await dest.close()
        assert ("S3 destination bkt" in "".join(reasons)) is not healthy

    async def test_a_healthy_bucket_is_asked_once_per_worker(self, s3: FakeS3) -> None:
        async with loop_pool_scope():
            for _ in range(3):
                dest = make(s3)
                assert await dest.health_check()
                await dest.close()
        assert len(s3.heads) == 1


async def test_the_objects_written_are_logged_without_their_keys(
    s3: FakeS3, caplog: pytest.LogCaptureFixture
) -> None:
    with caplog.at_level(logging.DEBUG, logger="reflowfy"):
        await write(make(s3, prefix="{name}"), [{"name": "ann"}, {"name": "bob"}])
    [line] = [r for r in caplog.records if getattr(r, "event", "") == "s3_objects_written"]
    assert (getattr(line, "objects"), getattr(line, "records")) == (2, 2)
    assert "ann" not in line.getMessage()


async def test_destinations_with_the_same_config_of_the_author_share_one_client(
    s3: FakeS3, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A ``Config`` a project keeps in a module, as it was before any client was made of it."""
    opened: List[Any] = []
    real_open = s3_module._open_client
    monkeypatch.setattr(
        s3_module, "_open_client", lambda given: opened.append(given) or real_open(given)
    )
    config = Config(retries={"total_max_attempts": 1})
    async with loop_pool_scope():
        for job in range(3):
            await write(make(s3, config=config), [{"id": job}], job=f"job-{job}")
    assert len(opened) == 1
    assert vars(config)["retries"] == {"total_max_attempts": 1}


async def test_the_client_is_closed_with_the_destination(
    s3: FakeS3, monkeypatch: pytest.MonkeyPatch
) -> None:
    closed: List[Any] = []
    monkeypatch.setattr("botocore.client.BaseClient.close", lambda self: closed.append(self))
    await write(make(s3), ROWS)
    assert len(closed) == 1
