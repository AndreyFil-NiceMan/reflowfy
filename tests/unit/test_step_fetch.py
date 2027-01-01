"""``source.fetch`` / ``fetch_async`` called by a pipeline's own code (``sources/step_fetch.py``).

Requests go to a small HTTP server standing in for Elasticsearch and a REST API, which
counts requests and connections.
"""

import asyncio
import json
import logging
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Dict, Iterator, List, Optional

import pytest
from prometheus_client import REGISTRY
from sqlalchemy import URL
from sqlalchemy.pool import NullPool

from reflowfy import (
    AsyncSource,
    BaseSource,
    RetryConfig,
    console_destination,
    elastic_source,
    id_based_api_source,
    s3_source,
    sql_source,
    transformation,
)
from reflowfy.core.exceptions import PipelineError, SourceError
from reflowfy.core.retry import count_retries
from reflowfy.execution.job_runner import run_job_records_async
from reflowfy.sources import elastic, step_fetch
from reflowfy.sources.mock import mock_source
from reflowfy.sources.sql import SqlSource
from reflowfy.sources.static import StaticSource
from reflowfy.sources.step_fetch import count_fetches, job_fetches
from reflowfy.worker.executor import WorkerExecutor
from reflowfy.worker.job_store import JobWrite
from reflowfy.worker.job_stats import JobStats, merge_parked_stats

FAST = RetryConfig(max_attempts=3, min_wait_seconds=0, max_wait_seconds=0, multiplier=0)


class Backend(ThreadingHTTPServer):
    request_queue_size = 128
    daemon_threads = True

    def __init__(self) -> None:
        super().__init__(("127.0.0.1", 0), _Handler)
        self.url = f"http://127.0.0.1:{self.server_port}"
        self.paths: List[str] = []
        self.conns = self.failures = 0
        self.docs = 1  # documents a search matches
        self.lock = threading.Lock()


class _Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server: Backend

    def setup(self) -> None:
        super().setup()
        with self.server.lock:
            self.server.conns += 1

    def log_message(self, *args: Any) -> None:
        pass

    def _answer(self) -> None:
        length = int(self.headers.get("content-length") or 0)
        sent = json.loads(self.rfile.read(length) or b"{}")
        backend, path = self.server, self.path
        with backend.lock:
            backend.paths.append(f"{self.command} {path}")
            fail = backend.failures > 0
            backend.failures -= fail
        code, body = 200, {}
        if fail:
            code = 503
        elif path.startswith("/u/"):
            body = {"id": path[3:]}
        elif path.startswith("/_search/scroll"):
            body = {"_scroll_id": "s", "hits": {"hits": []}}
        else:
            wanted = sent.get("query", {}).get("term", {}).get("id")
            hits = [{"_id": str(i), "_source": {"id": wanted}} for i in range(backend.docs)]
            hits = hits[: sent.get("size", 10)]
            body = {"_scroll_id": "s", "hits": {"hits": hits}}
        data = json.dumps(body).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("X-Elastic-Product", "Elasticsearch")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    do_GET = do_POST = do_DELETE = _answer


@pytest.fixture
def backend() -> Iterator[Backend]:
    server = Backend()
    thread = threading.Thread(target=server.serve_forever, args=(0.01,), daemon=True)
    thread.start()
    yield server
    server.shutdown()
    server.server_close()


@pytest.fixture(autouse=True)
def _propagate_logs(monkeypatch):
    monkeypatch.setattr(logging.getLogger("reflowfy"), "propagate", True)
    monkeypatch.setattr(step_fetch, "_blocking_warned", set())


def events(caplog: pytest.LogCaptureFixture, event: str) -> List[logging.LogRecord]:
    return [r for r in caplog.records if getattr(r, "event", None) == event]


def by_id(backend: Backend, value: Any, **kwargs: Any) -> Any:
    query = {"query": {"term": {"id": value}}}
    return elastic_source(url=backend.url, index="c", base_query=query, **kwargs)


class Pipeline:
    name = "ut_step_fetch"

    def __init__(self, *steps: Any, hook: Any = None) -> None:
        self.steps, self.hook, self.hook_results = list(steps), hook, []

    def define_transformations(self, records: List[Any], params: Dict[str, Any]) -> List[Any]:
        if self.hook is not None:
            self.hook_results.append(self.hook(params))
        return self.steps

    def define_destination(self, records: List[Any], params: Dict[str, Any]) -> Any:
        return console_destination()


async def run(pipeline: Pipeline, records: int = 2, params: Optional[Dict[str, Any]] = None) -> Any:
    source = StaticSource([{"id": i} for i in range(records)])
    return (await run_job_records_async(source, pipeline, {} if params is None else params))[1]


def noop(name: str) -> Any:
    @transformation(name)
    def step(records: Any, params: Any) -> Any:
        return records

    return step


class Counted(BaseSource):
    """Returns its rows, after failing ``failures`` times; class-level call count."""

    calls = 0

    def __init__(self, rows: Any = (), failures: int = 0, lazy: bool = False):
        super().__init__({"rows": list(rows), "failures": failures, "lazy": lazy})
        type(self).calls = 0

    def fetch(self, runtime_params: Dict[str, Any], limit: Optional[int] = None) -> Any:
        if self.config["lazy"]:
            return self._read()
        return list(self._read())

    def _read(self) -> Iterator[Any]:
        type(self).calls += 1
        if type(self).calls <= self.config["failures"]:
            raise SourceError("counted", "down", None)
        yield from self.config["rows"]

    def health_check(self) -> bool:
        return True


class NoTruth:
    def __bool__(self) -> bool:
        raise ValueError("ambiguous")


class Child(Counted):
    """Calls its parent's fetch, as a user's wrapper around a built-in source does."""

    def fetch(self, runtime_params: Dict[str, Any], limit: Optional[int] = None) -> Any:
        return [{"child": row} for row in super().fetch(runtime_params, limit)]


class CountedAsync(AsyncSource):
    calls = 0

    def __init__(self, failures: int = 0):
        super().__init__({"failures": failures})
        type(self).calls = 0

    async def fetch_async(self, runtime_params: Dict[str, Any], limit: Optional[int] = None) -> Any:
        type(self).calls += 1
        if type(self).calls <= self.config["failures"]:
            raise SourceError("counted", "down", None)
        return [{"n": 1}]

    def health_check(self) -> bool:
        return True


class TestInAStep:
    async def test_fetch_async_shares_one_client_and_sends_one_request_per_lookup(self, backend):
        @transformation("ut_sf_async", per_record=True, concurrency=4)
        async def add(record: Any, params: Any) -> Any:
            rows = await by_id(backend, record["id"]).fetch_async(params)
            return {**record, "found": rows[0]["data"]["id"]}

        records = await run(Pipeline(add), records=20)

        assert [r["found"] for r in records] == list(range(20))
        assert len(backend.paths) == 20 and all("_search" in p for p in backend.paths)
        assert backend.conns <= 4

    async def test_fetch_in_a_sync_step(self, backend):
        @transformation("ut_sf_sync", per_record=True)
        def add(record: Any, params: Any) -> Any:
            return {**record, "u": users(record["id"]).fetch(params)[0]["data"]}

        def users(key: int) -> Any:
            return id_based_api_source(backend.url, "/u/{id}", ids=[str(key)])

        records = await run(Pipeline(add), records=5)

        assert [r["u"]["id"] for r in records] == list("01234")
        assert backend.conns == 1

    async def test_different_credentials_do_not_share_a_client(self, backend):
        made: List[Any] = []

        @transformation("ut_sf_creds")
        def look(records: Any, params: Any) -> Any:
            for token in ("a", "b", "a"):
                source = id_based_api_source(
                    backend.url, "/u/{id}", ids=["1"], auth_type="bearer", auth_token=token
                )
                made.append(source._get_client())
            return records

        await run(Pipeline(look))
        assert made[0] is made[2] and made[0] is not made[1]
        assert all(client.is_closed for client in made)  # closed with the job

    async def test_a_large_result_is_read_in_full(self, backend):
        backend.docs = 3
        found: List[int] = []

        @transformation("ut_sf_full")
        def look(records: Any, params: Any) -> Any:
            found.append(len(by_id(backend, 1, size=3).fetch(params)))
            found.append(len(by_id(backend, 1, size=3).fetch(params, limit=3)))
            return records

        await run(Pipeline(look))
        assert found == [3, 3]
        kinds = ["scroll" if "scroll" in p else "search" for p in backend.paths]
        # A full page: again with a scroll (search, next page, clear). limit: one request.
        assert kinds == ["search", "scroll", "scroll", "scroll", "search"]

    async def test_a_blocking_fetch_in_an_async_step_is_warned_about_once(self, backend, caplog):
        @transformation("ut_sf_blocking", per_record=True)
        async def add(record: Any, params: Any) -> Any:
            by_id(backend, 1).fetch(params)
            return record

        await run(Pipeline(add), records=3)
        assert len(events(caplog, "fetch_blocks_event_loop")) == 1

    async def test_concurrent_fetch_async_runs_side_by_side(self):
        together = threading.Barrier(20)

        class Meets(Counted):
            def fetch(self, runtime_params: Any, limit: Optional[int] = None) -> Any:
                together.wait(30)  # passes only once all 20 are in here; else it raises
                return [1]

        fetched = await asyncio.gather(*(Meets().fetch_async({}) for _ in range(20)))
        assert fetched == [[1]] * 20

    async def test_sources_that_read_sources_do_not_run_out_of_threads(self):
        class Inner(AsyncSource):
            async def fetch_async(self, runtime_params: Any, limit: Optional[int] = None) -> Any:
                return await Counted([1]).fetch_async(runtime_params)

            def health_check(self) -> bool:
                return True

        class Outer(Counted):
            def fetch(self, runtime_params: Any, limit: Optional[int] = None) -> Any:
                time.sleep(0.05)  # until every thread is held by one of these
                return Inner({}).fetch(runtime_params)

        fetches = (Outer().fetch_async({}) for _ in range(step_fetch.MAX_THREADS + 8))
        results = await asyncio.wait_for(asyncio.gather(*fetches), 20)
        assert results == [[1]] * (step_fetch.MAX_THREADS + 8)


class TestRetry:
    def test_a_direct_fetch_honours_the_sources_retry(self):
        retries: Dict[str, int] = {}
        with count_retries(retries):
            assert Counted([1], failures=2).with_retry(FAST).fetch({}) == [1]
        assert Counted.calls == 3 and retries == {"source:Counted": 2}
        with pytest.raises(SourceError):
            Counted([1], failures=1).fetch({})
        assert Counted.calls == 1

    async def test_fetch_async_retries_sync_and_async_sources(self):
        assert await Counted([1], failures=2).with_retry(FAST).fetch_async({}) == [1]
        assert await CountedAsync(failures=2).with_retry(FAST).fetch_async({}) == [{"n": 1}]
        assert CountedAsync.calls == 3

    def test_a_lazy_source_is_retried_when_it_fails_while_read(self):
        assert Counted([1, 2], failures=1, lazy=True).with_retry(FAST).fetch({}) == [1, 2]

    def test_without_retry_a_lazy_result_stays_lazy(self):
        rows = Counted([1, 2], lazy=True).fetch({})
        assert Counted.calls == 0 and list(rows) == [1, 2]

    def test_what_a_custom_source_returns_reaches_its_caller_as_it_is(self):
        class Lookup(Counted):
            def fetch(self, runtime_params: Any, limit: Optional[int] = None) -> Any:
                return self.config["rows"][0]

        with job_fetches(), step_fetch.remembering():
            for returned in [{"rate": 2}, NoTruth()]:  # as a DataFrame, neither true nor false
                source = Lookup([returned]).with_retry(FAST)
                assert type(source.fetch({})) is type(source.fetch({})) is type(returned)

    def test_a_child_calling_its_parent_is_one_retried_fetch(self):
        source = Child([1], failures=2).with_retry(FAST)
        assert source.fetch({}) == [{"child": 1}]
        assert Child.calls == 3

    async def test_the_jobs_own_source_is_not_retried_twice(self):
        source = Counted([1], failures=9).with_retry(FAST)
        with pytest.raises(PipelineError):
            await run_job_records_async(source, Pipeline(), {})
        assert Counted.calls == 3
        source = CountedAsync(failures=9).with_retry(FAST)
        with pytest.raises(PipelineError):
            await run_job_records_async(source, Pipeline(), {})
        assert CountedAsync.calls == 3


class TestDefineTransformations:
    async def test_the_same_fetch_is_made_once_per_job(self):
        def hook(params: Any) -> Any:
            rows = Counted([{"tier": "gold"}]).fetch(params)
            total.append(Counted.calls)
            rows[0]["tier"] = "changed"  # its own copy: the next call is not affected
            return rows

        total: List[int] = []
        pipeline = Pipeline(noop("ut_sf_h1"), noop("ut_sf_h2"), hook=hook)
        await run(pipeline)
        assert total == [1, 0, 0]  # (the constructor resets the count)
        assert len(pipeline.hook_results) == 3

    async def test_an_async_source_and_fetch_async_too(self, backend):
        class Async(Pipeline):
            async def define_transformations(self, records: Any, params: Any) -> Any:
                self.hook_results.append(await by_id(backend, 5).fetch_async(params))
                self.hook_results.append(await CountedAsync().fetch_async(params))
                counts.append(CountedAsync.calls)
                return self.steps

        counts: List[int] = []
        await run(Async(noop("ut_sf_h3"), noop("ut_sf_h4")))
        assert counts == [1, 0, 0] and len(backend.paths) == 1

    async def test_a_param_a_step_changed_is_a_new_fetch(self, backend):
        @transformation("ut_sf_h5")
        def set_tier(records: Any, params: Any) -> Any:
            params["tier"] = "gold"
            return records

        def hook(params: Any) -> Any:
            return by_id(backend, "{{ tier }}").fetch(params)[0]["data"]["id"]

        pipeline = Pipeline(set_tier, noop("ut_sf_h6"), hook=hook)
        await run(pipeline, params={"tier": "none"})
        assert pipeline.hook_results == ["none", "gold", "gold"] and len(backend.paths) == 2

    async def test_a_failed_fetch_is_not_kept(self):
        seen: List[Any] = []

        def hook(params: Any) -> Any:
            source = flaky
            try:
                seen.append(source.fetch(params))
            except SourceError:
                seen.append("down")

        flaky = Counted([1], failures=1)
        await run(Pipeline(noop("ut_sf_h7"), hook=hook))
        assert seen == ["down", [1]]

    async def test_an_empty_result_is_asked_for_again(self):
        source = Counted([])
        await run(Pipeline(noop("ut_sf_h11"), hook=lambda params: source.fetch(params)))
        assert Counted.calls == 2

    async def test_a_large_result_is_not_kept_and_said(self, monkeypatch, caplog):
        monkeypatch.setattr(step_fetch, "MEMORY_MAX_BYTES", 10)
        calls: List[int] = []

        def hook(params: Any) -> Any:
            Counted(["x" * 50]).fetch(params)
            calls.append(Counted.calls)

        await run(Pipeline(noop("ut_sf_h8"), hook=hook))
        assert calls == [1, 1]
        assert events(caplog, "hook_fetch_not_kept")

    async def test_state_outside_the_config_makes_it_another_fetch(self):
        class Keyed(Counted):
            def __init__(self, key: str):
                super().__init__()
                self.key = key

            def fetch(self, runtime_params: Any, limit: Optional[int] = None) -> Any:
                return [self.key]

        def hook(params: Any) -> Any:
            return Keyed("a").fetch(params) + Keyed("b").fetch(params)

        pipeline = Pipeline(noop("ut_sf_h9"), hook=hook)
        await run(pipeline)
        assert pipeline.hook_results == [["a", "b"]] * 2

    async def test_params_and_rows_that_cannot_be_copied_still_work(self):
        lock = threading.Lock()

        class Locks(Counted):
            def fetch(self, runtime_params: Any, limit: Optional[int] = None) -> Any:
                return [lock]

        def hook(params: Any) -> Any:
            return Counted([1]).fetch(params) + Locks().fetch({})

        pipeline = Pipeline(noop("ut_sf_h10"), hook=hook)
        await run(pipeline, params={"odd": {("a", 1): 1, 2: 3, "b": lock}})
        assert pipeline.hook_results == [[1, lock]] * 2

    async def test_a_step_reads_again_every_time(self):
        calls: List[int] = []
        source = Counted([1])

        @transformation("ut_sf_fresh")
        def twice(records: Any, params: Any) -> Any:
            source.fetch(params)
            source.fetch(params)
            calls.append(Counted.calls)
            return records

        await run(Pipeline(twice))
        assert calls == [2]


class TestConnections:
    def test_outside_a_job_a_source_keeps_its_own(self, backend):
        source = by_id(backend, 1)
        assert source._get_client() is source._get_client()
        assert source._client is not None

    def test_sql_engines_are_shared_in_a_job_except_in_memory(self, tmp_path):
        def engine(url: str, **kwargs: Any) -> Any:
            return sql_source(url, "SELECT 1", **kwargs)._get_client()

        file = f"sqlite:///{tmp_path}/x.db"
        with job_fetches():
            assert engine(file) is engine(file)
            assert engine(file).pool._max_overflow == step_fetch.MAX_THREADS
            assert engine(file, max_overflow=1).pool._max_overflow == 1
            assert engine(file, poolclass=NullPool) is engine(file, poolclass=NullPool)
            assert engine(file, poolclass=NullPool) is not engine(file)
            assert engine("sqlite://") is not engine("sqlite://")

    def test_two_logins_never_share_an_engine(self):
        def engine(password: str) -> Any:
            url = URL.create("postgresql", "u", password, "db")  # its repr is u:***@db
            return sql_source(url, "SELECT 1")._get_client()

        with job_fetches():
            assert engine("a") is engine("a") is not engine("b")

    def test_s3_clients_are_shared_in_a_job(self):
        def client() -> Any:
            return s3_source("b", region_name="us-east-1")._get_client()

        with job_fetches():
            assert client() is client()
        assert client() is not client()

    def test_a_source_kept_between_jobs_keeps_its_connection(self, tmp_path):
        kept = sql_source("", "SELECT 1")
        engines = []
        for db in ["a", "a", "a", "a", "b"]:
            kept.config["connection_url"] = f"sqlite:///{tmp_path}/{db}.db"
            with job_fetches():
                engines.append(kept._get_client())
        first, second, third, fourth, other = engines
        assert first is not second  # until a second job reads it, it is the job's own
        assert second is third is fourth
        assert other is not second and str(other.url).endswith("b.db")

    def test_a_source_that_cannot_be_hashed_uses_the_jobs_connection(self, tmp_path):
        class ById(SqlSource):
            __hash__ = None

        source = ById(f"sqlite:///{tmp_path}/a.db", "SELECT 1")
        with job_fetches():
            assert source._get_client() is source._get_client()

    def test_a_fetch_still_running_after_its_job_opens_nothing(self):
        with pytest.raises(RuntimeError, match="has ended"), job_fetches():
            step_fetch._job.get().close()
            step_fetch.shared_client(Counted(), {}, lambda: "client", lambda c: None)

    def test_a_client_that_fails_to_close_does_not_fail_the_job(self, caplog):
        def broken(client: Any) -> None:
            raise RuntimeError("closed already")

        with caplog.at_level(logging.DEBUG, "reflowfy"), job_fetches():
            assert step_fetch.shared_client(Counted(), {}, lambda: "client", broken) == "client"
        assert "RuntimeError" in caplog.text


class TestApiIds:
    def test_an_empty_list_is_no_ids_not_the_pushed_ones(self, backend):
        params = {"pushed_records": ["8", "9"], "ids": ["7"]}

        def fetched(ids: Any) -> List[Any]:
            source = id_based_api_source(backend.url, "/u/{id}", ids=ids)
            return [r["data"]["id"] for r in source.fetch(params)]

        assert fetched([]) == []
        assert fetched(None) == ["8", "9"]
        assert fetched(["1"]) == ["1"]


class TestCounted:
    async def test_stats_log_and_metric(self, caplog, monkeypatch):
        async def save(execution_id: str, job_id: str, stats: JobStats, retry_in: Any = None):
            saved.append(stats.to_dict())
            return JobWrite.SAVED

        @transformation("ut_sf_counted", per_record=True)
        async def add(record: Any, params: Any) -> Any:
            return {
                **record,
                "rows": len(await mock_source([{"a": 1}, {"a": 2}]).fetch_async(params)),
            }

        saved: List[Dict[str, Any]] = []
        worker = WorkerExecutor(database_url="postgresql://x/y")
        monkeypatch.setattr(worker, "_save_outcome", save)
        from reflowfy.core.registry import pipeline_registry

        monkeypatch.setattr(pipeline_registry, "get", lambda name: Pipeline(add))
        from reflowfy.reflow_manager.pipeline_runner import build_job_payload

        metadata = {"batch_id": "b", "created_at": "t", "runtime_params": {}}
        source = StaticSource([{"id": 1}, {"id": 2}, {"id": 3}])
        payload = build_job_payload("e", "j", Pipeline.name, source, metadata)
        labels = {"pipeline": Pipeline.name, "source": "MockSource"}
        before = REGISTRY.get_sample_value("reflowfy_source_fetches_total", labels) or 0

        with caplog.at_level(logging.INFO, "reflowfy"):
            assert await worker.execute_job(json.loads(json.dumps(payload))) is True

        fetched = saved[-1]["source_fetches"]["MockSource"]
        assert (fetched["calls"], fetched["records"]) == (3, 6)
        assert "StaticSource" not in saved[-1]["source_fetches"]  # the job's own source
        after = REGISTRY.get_sample_value("reflowfy_source_fetches_total", labels)
        assert after == before + 3
        (line,) = events(caplog, "source_fetches")
        assert "MockSource x3 (6 records)" in line.getMessage()

    async def test_nothing_is_added_when_no_step_fetches(self, caplog):
        counts: Dict[str, Any] = {}
        with count_fetches(counts), caplog.at_level(logging.INFO, "reflowfy"):
            await run(Pipeline(noop("ut_sf_none")))
        assert counts == {} and not events(caplog, "source_fetches")
        assert "source_fetches" not in JobStats().to_dict()

    async def test_a_lazy_nested_fetch_counts_once_when_read(self):
        class Lazy(Counted):
            def fetch(self, runtime_params: Any, limit: Optional[int] = None) -> Any:
                yield from super().fetch(runtime_params, limit)

        counts: Dict[str, Any] = {}
        with count_fetches(counts), job_fetches():
            assert list(Lazy(["{{ x }}", 2]).fetch({})) == ["{{ x }}", 2]
        assert (counts["Lazy"]["calls"], counts["Lazy"]["records"]) == (1, 2)

    def test_a_parked_job_adds_up_what_its_deliveries_fetched(self):
        first = {"source_fetches": {"S": {"calls": 1, "records": 2, "seconds": 0.1}}}
        assert merge_parked_stats(first, {})["source_fetches"] == first["source_fetches"]
        more = {"source_fetches": {**first["source_fetches"], "T": {"calls": 1}}}
        merged = merge_parked_stats(first, more)["source_fetches"]
        assert merged == {"S": {"calls": 2, "records": 4, "seconds": 0.2}, "T": {"calls": 1}}


def test_a_method_that_is_not_a_coroutine_is_left_alone():
    class Odd(Counted):
        def fetch_async(self, runtime_params: Any, limit: Optional[int] = None) -> Any:
            return "mine"

    assert Odd().fetch_async({}) == "mine"


class _Stops(BaseSource):
    """A source whose ``fetch`` lets ``next()`` run out."""

    def __init__(self) -> None:
        super().__init__({})

    def fetch(self, runtime_params: Any, limit: Optional[int] = None) -> List[Any]:
        return [next(iter([]))]

    def health_check(self) -> bool:
        return True


@pytest.mark.parametrize("nested", [False, True])
def test_a_fetch_that_raises_stop_iteration_fails_instead_of_hanging(nested: bool) -> None:
    # Python 3.11 and 3.12 cannot put a StopIteration into a Future: the await never ended.
    async def read() -> None:
        with step_fetch._set(step_fetch._in_pool, nested):
            await asyncio.wait_for(_Stops().fetch_async({}), 5)

    with pytest.raises(Exception, match="StopIteration") as caught:
        asyncio.run(read())
    assert not isinstance(caught.value, (StopIteration, asyncio.TimeoutError))


async def test_saying_that_a_size_is_ignored_changes_no_fetch(backend, caplog, monkeypatch):
    """The source kept that it had said so, and what a step's fetch is remembered by is what the
    source holds: the hook's next read was another request, and could see another answer."""
    monkeypatch.setattr(elastic, "_sized", set())
    query = {"query": {"match_all": {}}, "size": 1}
    rules = elastic_source(url=backend.url, index="rules", base_query=query)

    @transformation("ut_sf_reads_rules", per_record=True)
    def reads(record: Any, params: Any) -> Any:
        source = elastic_source(url=backend.url, index="rules", base_query=query)
        return {**record, "rules": len(source.fetch(params))}

    await run(Pipeline(reads, noop("ut_sf_rules"), hook=rules.fetch), records=5)
    searches = [p for p in backend.paths if "/rules/_search" in p]
    assert len(searches) == 1 + 5  # the hook's one, however often it is asked; one per record
    assert len(events(caplog, "source_option_ignored")) == 1
