"""Pipelines for the medium and low faults of the 2026-12-23 bug hunt in the services, the
sources and the destinations (``tests/e2e/test_service_faults.py``, and over Kafka
``tests/e2e_distributed/test_service_faults.py``).

Everything is sent to the mock's ``/gaps/{run}/{name}``.

``e2e_service_send``      what a request to an API holds, and how a send may fail (``how``)
``e2e_service_steps``     a step's own errors, skips, and values JSON has no form for (``how``)
``e2e_service_sources``   SQL text, answers of an API, S3 files, dropped connections (``kind``)
``e2e_service_parked``    a rate-limited job whose destination is chosen per slice (``how``)
``e2e_service_sliced``    the same, transformed one slice at a time
``e2e_service_params``    parameters of two types, a default that is a credential
``e2e_service_schedule``  a schedule whose name is free text
"""

import asyncio
import enum
import threading
from http.server import ThreadingHTTPServer
from typing import Any, Dict, List, Union, cast

from typing_extensions import Annotated, NotRequired

from reflowfy import (
    AbstractPipeline,
    BaseSource,
    Param,
    PushPipeline,
    RetryConfig,
    RuntimeParams,
    SkipJob,
    SkipRecord,
    api_destination,
    destination,
    elastic_source,
    id_based_api_source,
    job,
    kafka_destination,
    mock_source,
    sql_source,
    start_pipeline,
    transformation,
)
from reflowfy.core.abstract_pipeline import ScheduledRun
from reflowfy.core.job_retry import JobRetryConfig
from reflowfy.observability.logging import get_logger
from tests.e2e.test_pipelines.each_record import each_record
from tests.e2e.test_pipelines.silent_faults_pipelines import (
    KAFKA_SERVERS,
    KAFKA_TOPIC,
    MOCK_BASE,
    SQL_URL,
    FaultBucket,
    fail_once,
)

logger = get_logger(__name__)

RETRY = RetryConfig(max_attempts=3, min_wait_seconds=0.05, max_wait_seconds=0.1)


class ServiceParams(RuntimeParams, total=False):
    run: str
    how: Annotated[NotRequired[str], Param("Which case", default="text")]


def _to(runtime_params: Any, name: str, **options: Any) -> Any:
    run = runtime_params.get("run", "x")
    options.setdefault("retry_config", RETRY)
    return api_destination(url=f"{MOCK_BASE}/gaps/{run}/{name}", **options)


# ----- what is sent -------------------------------------------------------------------------------


def _tenant_as_name(record: Any) -> Dict[str, str]:
    return {record["tenant"]: "v"}


class E2EServiceSend(PushPipeline[ServiceParams]):
    name = "e2e_service_send"

    def define_transformations(self, records: List[Any], runtime_params: ServiceParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: ServiceParams) -> Any:
        how = runtime_params.get("how", "text")
        if how == "job_header":
            return _to(runtime_params, "dest", body=records, headers=cast(Any, {"X-Retry": 5}))
        if how == "half_login":
            return kafka_destination(
                KAFKA_SERVERS,
                KAFKA_TOPIC,
                security_protocol="SASL_PLAINTEXT",
                sasl_username="app",
                sasl_password="",
            )
        if how == "login":
            return _to(
                runtime_params,
                "dest",
                body=records,
                headers={"authorization": "Bearer old"},
                auth_type="bearer",
                auth_token="new",
            )
        if how == "unhealthy":
            # A worker trusts a host that answered for 30 s: a header of its own makes this
            # another client, so another check.
            headers = {"X-Run": str(runtime_params.get("run"))}
            return _to(runtime_params, "dest?head_status=503", body=records, headers=headers)
        options: Dict[str, Any] = {
            "text": {
                "headers": {"X-Tenant": "{ok}"},
                "params": {"whole": "{ok}", "partial": "is-{ok}", "none": "n-{gone}"},
                "params_field": "query",
            },
            "header": {"headers": {"X-Tenant": "{tenant}"}},
            "header_name": {"headers": _tenant_as_name},
            "failing": {},
        }[how]
        url = "{id}?flag={ok}&status={status}&delay={delay}" if how == "failing" else "{id}?v={ok}"
        return each_record(_to(runtime_params, url, method="PUT", **options))


# ----- steps --------------------------------------------------------------------------------------


@transformation(per_record=True, timeout=5)
async def e2e_service_own_timeout(record: Any, runtime_params: ServiceParams) -> Any:
    raise TimeoutError("the lookup did not connect")


@transformation(per_record=True, timeout=0.2)
async def e2e_service_slow(record: Any, runtime_params: ServiceParams) -> Any:
    await asyncio.sleep(30)


@transformation
def e2e_service_exit(records: List[Any], runtime_params: ServiceParams) -> Any:
    raise GeneratorExit("a sync step's own")


@transformation
async def e2e_service_async_exit(records: List[Any], runtime_params: ServiceParams) -> Any:
    raise GeneratorExit("an async step's own")


@transformation
def e2e_service_lookup(records: List[Any], runtime_params: ServiceParams) -> Any:
    table: Dict[str, int] = {}
    return [{**r, "rate": table["eur"]} for r in records]


@transformation
def e2e_service_read_field(records: List[Any], runtime_params: ServiceParams) -> Any:
    return [{**r, "twice": r["amount"] * 2} for r in records]


@transformation(per_record=True)
def e2e_service_skips(record: Any, runtime_params: ServiceParams) -> Any:
    if record["id"] == 1:
        raise SkipRecord("not wanted")
    raise SkipJob("the rest is old")


@transformation(per_record=True, concurrency=1)
async def e2e_service_async_skips(record: Any, runtime_params: ServiceParams) -> Any:
    if record["id"] == 1:
        raise SkipRecord("not wanted")
    raise SkipJob("the rest is old")


@transformation
def e2e_service_logs(records: List[Any], runtime_params: ServiceParams) -> Any:
    loop: Dict[str, Any] = {}
    loop["self"] = loop
    run = runtime_params.get("run", "x")
    logger.info(f"{run} named", extra={"error": "text", "host": "text", "asked": 1})
    odd = {1: float("nan"), (2, 3): [float("inf")]}
    logger.info(f"{run} odd", extra={"odd": odd, "loop": loop})
    return records


@transformation
def e2e_service_fail_once(records: List[Any], runtime_params: ServiceParams) -> Any:
    fail_once(cast(Any, runtime_params), "service")
    return records


class E2EServiceSteps(PushPipeline[ServiceParams]):
    name = "e2e_service_steps"
    job_retry = JobRetryConfig(max_retries=1, backoff_seconds=0.1, retry_on=(ConnectionError,))

    def define_transformations(self, records: List[Any], runtime_params: ServiceParams) -> Any:
        return {
            "own_timeout": [e2e_service_own_timeout],
            "slow": [e2e_service_slow],
            "exit": [e2e_service_exit],
            "async_exit": [e2e_service_async_exit],
            "lookup": [e2e_service_lookup],
            "field": [e2e_service_read_field],
            "skips": [e2e_service_skips],
            "async_skips": [e2e_service_async_skips],
            "logs": [e2e_service_logs],
            "retried": [e2e_service_fail_once],
        }[runtime_params.get("how", "lookup")]

    def define_destination(self, records: List[Any], runtime_params: ServiceParams) -> Any:
        return _to(runtime_params, "dest", body=records)

    def on_execution_failed(self, summary: Any, runtime_params: Any) -> None:
        if runtime_params.get("how") == "own_timeout":
            raise RuntimeError("the hook's own error")


# ----- sources ------------------------------------------------------------------------------------


class ServiceSourceParams(RuntimeParams, total=False):
    run: str
    kind: Annotated[NotRequired[str], Param("sql | api | not_json | ...", default="sql")]


class Colour(enum.Enum):
    RED = "red"


class ServiceOpenSource(BaseSource):
    """Its config can hold what JSON cannot: an open client."""

    def __init__(self, client: Any = None) -> None:
        super().__init__({"client": client})

    def fetch(self, runtime_params: Any, limit: Any = None) -> List[Any]:
        return [{"id": 1, "colour": Colour.RED, "tags": {"b", "a", "c"}}]

    def health_check(self) -> bool:
        return True


class _LongRows(FaultBucket):
    objects = {
        "a.csv": b"n,day\r\n3,wed,more,and more\r\n4,thu\r\n",
        "b.csv": b"n,_extra\r\n5,own,more\r\n",
    }


@transformation
def e2e_service_read_s3(records: List[Any], runtime_params: ServiceSourceParams) -> Any:
    from reflowfy import s3_source  # boto3 is optional

    keys: Dict[str, Any] = {"aws_access_key_id": "e2e", "aws_secret_access_key": "e2e"}
    server = ThreadingHTTPServer(("127.0.0.1", 0), _LongRows)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    address = f"http://127.0.0.1:{server.server_port}"
    try:
        source = s3_source("b", content_type="csv", endpoint_url=address, **keys)
        rows = [record["data"] for record in source.fetch(runtime_params)]
    finally:
        server.shutdown()
        server.server_close()
    try:  # nobody listens there any more
        list(s3_source("b", endpoint_url=address, **keys).split({}))
        planned = "planned"
    except Exception as e:
        planned = type(e).__name__
    return [{"data": {"rows": rows, "planned": planned}}]


@transformation
def e2e_service_look_up(records: List[Any], runtime_params: ServiceSourceParams) -> List[Any]:
    """Reads an Elasticsearch nobody listens at, as a search and as an aggregation."""
    days = {"composite": {"sources": [{"day": {"terms": {"field": "day"}}}]}}
    bodies: List[Dict[str, Any]] = [
        {"query": {"match_all": {}}},
        {"size": 0, "aggs": {"days": days}},
    ]
    said: List[str] = []
    for body in bodies:
        try:
            elastic_source("http://127.0.0.1:9", "x", body).fetch(runtime_params)
        except Exception as e:
            said.append(f"{type(e).__name__}: {e}")
    return [{"data": {"said": said}}]


class E2EServiceSources(AbstractPipeline[ServiceSourceParams]):
    name = "e2e_service_sources"

    def define_jobs(self, runtime_params: ServiceSourceParams) -> Any:
        kind, run = runtime_params.get("kind", "sql"), runtime_params.get("run", "x")
        if kind == "sql":
            return sql_source(
                SQL_URL,
                """SELECT g AS n, '{"a":true}; -- it''s' AS "a:b", 1 AS twice, 2 AS twice
                   FROM generate_series(1, {{ total_rows }}) AS g; /* the end; :done */""",
                id_column="n",
                batch_size=2,
            )
        if kind in ("api", "not_json"):
            path = "answer={id}"
            ids: List[Union[str, int]] = ["{}", "[]", "0", "null"]
            if kind == "not_json":
                path = "answer=<html>hidden</html>&id={id}"
                ids = ["7"]
            return id_based_api_source(
                MOCK_BASE, f"/gaps/{run}/asked?{path}", ids=ids, method="POST"
            )
        if kind == "gone":  # 404: no such record
            path = f"/gaps/{run}/asked?status={{id}}"
            return id_based_api_source(MOCK_BASE, path, ids=[200, 404], method="POST")
        if kind == "interval":
            days = """SELECT CAST(date '2026-01-01' + interval ':n days' AS text) AS day,
                      'a::n :no' AS v, $$c:d$$::text AS w"""
            return sql_source(SQL_URL, days, params={"n": 5})
        if kind == "quoted":
            return sql_source(SQL_URL, "SELECT 1 AS n WHERE 'a:b {{ run }}' <> ''")
        if kind == "no_batch":
            return id_based_api_source(MOCK_BASE, "/{id}", ids=[1], batch_size=0)
        if kind == "open":
            return ServiceOpenSource(threading.Lock())
        if kind == "closed":
            return ServiceOpenSource("plain")
        if kind == "elastic":
            return elastic_source(
                "http://127.0.0.1:9", "x", {"query": {"match_all": {}}}, docs_per_job=5
            )
        return job([{"data": {}}])

    def define_transformations(
        self, records: List[Any], runtime_params: ServiceSourceParams
    ) -> Any:
        steps: Dict[Any, Any] = {"s3": e2e_service_read_s3, "lookup": e2e_service_look_up}
        kind = runtime_params.get("kind")
        return [steps[kind]] if kind in steps else []

    def define_destination(self, records: List[Any], runtime_params: ServiceSourceParams) -> Any:
        return _to(runtime_params, "dest", body=[r.get("data", r) for r in records])


# ----- jobs sent in slices ------------------------------------------------------------------------


@destination(per_record=True)
def e2e_service_router(record: Any, runtime_params: ServiceParams) -> Any:
    run = runtime_params.get("run", "x")
    start_pipeline("e2e_fault_child", records=[record], params={"run": run})
    return _to(runtime_params, "{id}", method="PUT")


@destination(per_record=True)
def e2e_service_picky(record: Any, runtime_params: ServiceParams) -> Any:
    if record["id"].endswith("-0" if runtime_params.get("how") == "lost" else "-12"):
        raise SkipRecord("not wanted")
    # Two places for each record: a slice holds half the records the routing was asked about.
    return [_to(runtime_params, to, method="PUT") for to in ("{id}", "copy-{id}")]


class E2EServiceParked(PushPipeline[ServiceParams]):
    """One job of all its records, transformed whole."""

    name = "e2e_service_parked"
    enable_duplicate_records = False
    dedup_key = "id"
    transform_per_slice = False

    def define_transformations(self, records: List[Any], runtime_params: ServiceParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: ServiceParams) -> Any:
        how = runtime_params.get("how")
        if how == "router":
            return e2e_service_router
        if how == "last" and not any(r["id"].endswith("-13") for r in records):
            raise SkipJob("nothing urgent")
        if how in ("urgent", "picky", "lost", "child") and not any(
            r.get("urgent") for r in records
        ):
            raise SkipJob("nothing urgent")
        if how in ("picky", "lost"):
            return e2e_service_picky
        if how == "child":
            run = runtime_params.get("run", "x")
            start_pipeline("e2e_fault_child", records=records, params={"run": run})
        if how == "second" and not any(r["id"].endswith("-0") for r in records):
            fail_once(cast(Any, runtime_params), "second slice")
        if how == "refused":  # the record whose first tries the server refuses says how many
            asked = {"fail_first": "{refusals}"}
            return each_record(_to(runtime_params, "{id}", method="PUT", params=asked))
        if how == "urgent":  # asked again after duplicates were dropped: not so for a decorated one
            return _to(runtime_params, "{id}", method="PUT").for_each_record()
        return each_record(_to(runtime_params, "{id}", method="PUT"))


@transformation(per_record=True)
def e2e_service_mark(record: Any, runtime_params: ServiceParams) -> Any:
    if runtime_params.get("how") == "refused" and record["id"].endswith("-12"):
        raise SkipRecord("not wanted")
    last = record["id"].endswith("-13")
    return {**record, "marked": True, "refusals": RETRY.max_attempts if last else 0}


class E2EServiceSliced(E2EServiceParked):
    """The same job, each slice transformed as it is sent."""

    name = "e2e_service_sliced"
    transform_per_slice = None

    def define_transformations(self, records: List[Any], runtime_params: ServiceParams) -> Any:
        return [e2e_service_mark]


class E2EServiceWindowed(PushPipeline[ServiceParams]):
    name = "e2e_service_windowed"
    record_rate_windowed_routing = True
    transform_per_slice = False

    def define_transformations(self, records: List[Any], runtime_params: ServiceParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: ServiceParams) -> Any:
        if runtime_params.get("how") == "picky":
            return e2e_service_picky
        run = runtime_params.get("run", "x")
        start_pipeline("e2e_fault_child", records=records, params={"run": run})
        return each_record(_to(runtime_params, "{id}", method="PUT"))


# ----- parameters and schedules -------------------------------------------------------------------


class ServiceTypeParams(RuntimeParams, total=False):
    run: str
    amount: Annotated[NotRequired[Union[int, float]], Param("A number", default=1)]
    code: Annotated[NotRequired[Union[int, str]], Param("Text or a number", default="5")]
    api_key: Annotated[NotRequired[str], Param("A credential", default="e2e-hidden-default")]
    refresh_token: Annotated[NotRequired[bool], Param("A flag", default=False)]
    tags: Annotated[NotRequired[List[str]], Param("Grown for every job", default=[])]


class E2EServiceParams(PushPipeline[ServiceTypeParams]):
    name = "e2e_service_params"
    records_per_job = 1

    def define_source(self, records: List[Any], runtime_params: ServiceTypeParams) -> Any:
        [pushed] = records
        runtime_params.get("tags", []).append(str(pushed["id"]))
        return mock_source([{"id": pushed["id"]}])

    def define_transformations(self, records: List[Any], runtime_params: ServiceTypeParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: ServiceTypeParams) -> Any:
        shown = {
            "amount": runtime_params.get("amount"),
            "code": runtime_params.get("code"),
            "tags": runtime_params.get("tags"),
            "default_key": runtime_params.get("api_key") == "e2e-hidden-default",
        }
        return _to(runtime_params, "dest", body=[shown])


class E2EServiceSchedule(AbstractPipeline[RuntimeParams]):
    name = "e2e_service_schedule"
    schedules = [ScheduledRun(name="nightly/eu & west", cron="* * * * *")]

    def define_jobs(self, runtime_params: RuntimeParams) -> Any:
        return job([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return _to({"run": "service-schedule"}, "dest", body=records)
