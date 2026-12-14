# Recipes

> Online: https://reflowfy.dev/recipes

Complete pipelines for the shapes most requests take. Copy one, then change the names, fields and
URLs. Each section ends with why it is written the way it is, and what its tests cannot see.

## API to routed Kafka, daily, deduplicated

Pull pages from a REST API, drop and reshape records, send each record to a topic chosen by a
field plus an optional audit copy, run every night, and never send a record twice. Everything
below runs offline, in pytest or as a script, through `reflowfy.testing.run_pipeline`:

```python
# example: runs as-is
import datetime
import os
from typing import Any, Dict, Iterator, List, Optional

import httpx
from typing_extensions import Annotated, NotRequired

from reflowfy import (
    AbstractPipeline,
    BaseSource,
    JobRetryConfig,
    Param,
    Records,
    RetryConfig,
    RuntimeParams,
    ScheduledRun,
    SkipRecord,
    api_destination,
    destination,
    fan_out,
    kafka_destination,
    secret,
    transformation,
)
from reflowfy.testing import assert_ok, run_pipeline


class OrdersPageSource(BaseSource):
    """One job per page. The token travels as a reference, never as a value."""

    secret_fields = ("token",)

    def __init__(self, url: str, token: Any, day: str, page: int = 1, pages: int = 3):
        super().__init__({"url": url, "token": token, "day": day, "page": page, "pages": pages})

    def split(self, runtime_params: Dict[str, Any]) -> Iterator["OrdersPageSource"]:
        c = self.config
        for page in range(1, c["pages"] + 1):  # no network here: split only cuts
            yield OrdersPageSource(c["url"], c["token"], c["day"], page, c["pages"])

    def fetch(self, runtime_params: Dict[str, Any], limit: Optional[int] = None) -> List[Any]:
        c = self.config
        response = httpx.get(
            c["url"],
            params={"day": c["day"], "page": c["page"]},
            headers={"Authorization": f"Bearer {c['token']}"},
            timeout=30,
        )
        response.raise_for_status()
        return [{"data": item} for item in response.json()]  # wrap, as the built-in sources do

    def health_check(self) -> bool:
        return True


class OrdersParams(RuntimeParams, total=False):
    day: Annotated[NotRequired[str], Param("YYYY-MM-DD; empty means today")]
    tax_rates: Annotated[NotRequired[dict], Param("rate per region", default={"default": 0.1})]


@transformation("doc_recipe_priced", per_record=True)
def priced(record, runtime_params: OrdersParams):
    data = dict(record["data"])
    if not (data.get("customer") or {}).get("email"):
        raise SkipRecord("missing email")
    rates = runtime_params.get("tax_rates") or {}
    data["amount"] = data["amount_cents"] / 100
    data["tax"] = round(data["amount"] * rates.get(data["region"], rates.get("default", 0)), 2)
    return {"data": data}


def topic_for(region: str) -> str:
    return {"eu": "orders-eu", "us": "orders-us"}.get(region, "orders-other")


@destination("doc_recipe_by_region", per_record=True)
def by_region(record, runtime_params):
    return kafka_destination(
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
        topic=topic_for(record["data"]["region"]),
        value_field="data",
        key="{data.id}",
    )


class OrdersToWarehouse(AbstractPipeline[OrdersParams]):
    name = "doc_recipe_orders_to_warehouse"
    enable_duplicate_records = False
    dedup_key = staticmethod(lambda record, params: record["data"]["id"])  # records are wrapped
    job_retry = JobRetryConfig(max_retries=3, backoff_seconds=30)
    schedules = [ScheduledRun(name="daily", cron="0 2 * * *", params={})]  # 02:00 UTC

    def define_source(self, runtime_params: OrdersParams):
        day = runtime_params.get("day") or datetime.date.today().isoformat()
        source = OrdersPageSource(
            os.getenv("SHOP_API_URL", "https://api.shop.example.com/v1/orders"),
            secret("SHOP_API_TOKEN"),
            day,
        )
        return source.with_retry(RetryConfig(max_attempts=3, min_wait_seconds=2))

    def define_transformations(self, records: Records, runtime_params: OrdersParams):
        return [priced]

    def define_destination(self, records: Records, runtime_params: OrdersParams):
        audit = api_destination(
            url="https://audit.example.com/orders/{data.id}",
            method="POST",
            per_record=True,
            body_field="data",
        )
        return fan_out(by_region, audit, optional=[audit])


os.environ.setdefault("SHOP_API_TOKEN", "test-token")  # secret() reads it when planning

orders = [
    {"id": 1, "status": "paid", "amount_cents": 1000, "region": "eu", "customer": {"email": "a@x"}},
    {"id": 2, "status": "paid", "amount_cents": 500, "region": "br", "customer": {}},
]
result = run_pipeline("doc_recipe_orders_to_warehouse", records=orders)  # replaces the source
assert_ok(result)
assert [r["data"]["tax"] for r in result.sent] == [1.0]
assert result.skip_reasons == {"missing email": 1}

# Routing is not visible in result.sent (a capture replaces the destination): ask the router.
assert by_region().destination_for_record({"data": {"region": "eu"}}, {}).config["topic"] == "orders-eu"
assert topic_for("br") == "orders-other"

# Planning needs no network: three jobs, one per page.
assert [s.config["page"] for s in OrdersPageSource("u", "t", "d").split({})] == [1, 2, 3]
```

### Why it is written this way

- **No built-in source pages a REST API**, so the recipe has a small `BaseSource`: `split()`
  yields one narrowed source per page (it must not fetch), `fetch()` reads that page.
  `id_based_api_source` is for one request per id, not paging. See
  [Custom sources](./sources/custom-sources.md).
- **A custom `fetch` is not wrapped for you.** Built-in sources yield `{"data": item}`; doing the
  same keeps shared steps, `make_records` and `value_field="data"` in agreement. See
  [Typed records](./core-concepts/pipelines/typed-records.md#the-record-shape).
- **The token is `secret("ENV")` in the source config** and named in `secret_fields`. It is
  serialized as a reference and each worker reads its own environment. `reflowfy test` fails
  with a clear `SecretError` when the variable is unset. See
  [Secrets and API auth](./core-concepts/secrets-and-auth.md).
- **`dedup_key` as a string reads a top-level key**: `dedup_key = "id"` would look up
  `record["id"]`, which a wrapped record does not have. The lambda reaches `record["data"]["id"]`.
  See [Deduplication](./operations/deduplication.md#dedup_key-what-identifies-a-record).
- **A dynamic default (today) is not a `Param` default**, which is a fixed value. The key is
  optional with no default, and the hook computes it. See
  [Pipeline parameters](./core-concepts/pipelines/pipeline-parameters.md#what-each-declaration-means).
- **Dict parameters are JSON** on the command line: `-p 'tax_rates={"eu": 0.2, "default": 0.1}'`.
- **Retries on purpose**: the source's `retry`, the destinations' own `retry_config` (3 attempts
  by default), and `job_retry` for a whole failed job. Bad data (`KeyError`, `ValueError`,
  `PermanentDestinationError`, validation errors) is never retried by default. Note that
  `response.raise_for_status()` raises `httpx.HTTPStatusError`, which the default `retry_on`
  does not include. See [Retries](./operations/retries.md).
- **The audit copy is optional**: `fan_out(by_region, audit, optional=[audit])`, with the same
  instance in both places. See
  [Per-record destinations and fan-out](./destinations/per-record-destinations.md).
- **Topic names live in one function** (`topic_for`), so routing can be asserted without Kafka.
- **Cron is UTC.** `0 2 * * *` is 02:00 UTC. See [Scheduling](./operations/scheduling.md).

### What the tests cannot see

The Kafka topics, the audit calls, deduplication (claimed in PostgreSQL) and the schedule need a
broker, PostgreSQL and the manager: run the stack with `reflowfy run --build` before calling them
verified.

## Pushed records, a lookup per record, a PUT per record, then a digest

Records are pushed in by the caller, each is enriched by an HTTP lookup and kept or dropped,
written with one request per record, and when the whole run ends a second pipeline receives the
total.

```python
import os

from typing_extensions import Annotated, Required

from reflowfy import (
    AbstractPipeline,
    ExecutionSummary,
    Param,
    PushPipeline,
    RuntimeParams,
    api_destination,
    job,
    run_pipeline,
)


class EnrichCustomers(PushPipeline[RuntimeParams]):
    name = "enrich_customers"
    records_per_job = 50  # default 100

    def define_transformations(self, records, runtime_params):
        # RiskScore: the RecordTransformation on the per-record page.
        # Pushed records are raw dicts: record["id"], not record["data"]["id"].
        return [RiskScore()]

    def define_destination(self, records, runtime_params):
        key = os.environ.get("CRM_API_KEY")
        if not key:
            raise RuntimeError("CRM_API_KEY is not set")
        return api_destination(
            url="https://crm.example.com/customers/{id}",
            method="PUT",
            per_record=True,
            headers={"X-Api-Key": key},
        )  # a 4xx is never retried, a 5xx is

    def on_execution_complete(self, summary: ExecutionSummary, runtime_params):
        run_pipeline("customer_digest", {"sent": summary.records_out})


class DigestParams(RuntimeParams, total=False):
    sent: Annotated[Required[int], Param("customers sent")]


class CustomerDigest(AbstractPipeline[DigestParams]):
    name = "customer_digest"

    def define_jobs(self, runtime_params: DigestParams):  # no source needed
        yield job([{"sent": runtime_params.get("sent", 0)}])

    def define_transformations(self, records, runtime_params):
        return []

    def define_destination(self, records, runtime_params):
        return api_destination(
            url="https://crm.example.com/digests",
            method="POST",
            body={"sent": runtime_params.get("sent", 0)},  # one request per job, body verbatim
        )
```

- `RiskScore` is the shared-client step from
  [Per-record and async transformations](./core-concepts/per-record-and-async.md#one-shared-client-recordtransformation).
- A pipeline needs no source when it overrides `define_jobs`: `yield job([...])` makes one job
  whose record is built from the params.
- The digest needs the run's **total**, which no single job knows, so it is started from the
  `on_execution_complete` hook with `run_pipeline`. A per-job `start_pipeline` would start one
  digest per job. See [Chaining pipelines](./operations/chaining.md#choosing-a-mechanism).
- Trigger it with `reflowfy test enrich_customers -p 'records=[{"id": 1, "email": "a@x"}]'`, or
  `{"records": [...]}` in the `/run` body. See [PushPipeline](./core-concepts/pipelines/push-pipeline.md).
- Test the steps with `apply_transformation` and `mock_http`, and the hook body with a hand-built
  `ExecutionSummary` and a patched `run_pipeline` (see
  [Testing pipelines](./testing/testing-pipelines.md#testing-hooks-and-chains)). The PUTs, the
  4xx/5xx retry rules and the chain itself only happen with Kafka, PostgreSQL and the manager
  running.

## Production checklist

Go through it before calling a pipeline done, and write down every item you could not check.

**Correctness**

- `name` is set and the pipeline shows up in `reflowfy test`; params are a typed dict; nothing
  per run is stored on `self`; imports come from `reflowfy`.
- A custom source: JSON config, a working `from_config` round trip, items wrapped as
  `{"data": item}`, credentials through `secret()` and `secret_fields`.
- Steps: `@transformation`, short fixed skip reasons (no record values), `on_error="skip"` only
  where dropping is right, and a test that asserts `result.skip_reasons`.
- `record_type` when the source data is untrusted, written as a plain `TypedDict` shape (see the
  caution in [Typed records](./core-concepts/pipelines/typed-records.md#checking-records-at-runtime)).

**Reliability**

- Retries chosen on purpose: source and step `RetryConfig`, destination `retry_config`,
  `job_retry` with `retry_on` / `never_retry`. Bad data is never retried; retryable errors are
  `SourceError` / `DestinationError` or listed in `retry_on` (`httpx.HTTPStatusError` is not a
  default).
- The sink is idempotent (a retry re-sends the whole job), or `enable_duplicate_records = False`
  with a `dedup_key` that reaches `record["data"][...]` and, for an API body, a `dedup_identity`
  naming the target.
- A rate limit set on purpose, or deliberately none.
- Optional destinations in `fan_out(..., optional=[...])`; an `on_execution_failed` hook that
  alerts, knowing a hook runs at most once and its failure shows only in `hook_error`.
- Kafka: SASL/TLS passed explicitly to `kafka_destination`; topic names in one function.

**Safety**

- No credentials or record values in logs, skip reasons, parameter defaults or error messages.
  `reflowfy test -vv` and `--json` print records: do not paste them from real data.
- Schedules: run the pipeline once by hand (or on staging) before enabling the cron; pause with
  `POST /schedules/{pipeline}/pause`.
- `REFLOWFY_API_TOKEN` set on the API and the manager; pipeline secrets set on the manager and
  every worker.

**Proof**

- `reflowfy test <name> --no-input` against the real source (or a stub), with counts compared to
  the data you know (`-l` raises the sample cap).
- pytest: the happy path, one dropped or invalid record, one failing dependency; offline through
  `run_pipeline`, stub servers through `allow_network=True`.
- A list of what was verified and what was not: Kafka sends, deduplication, schedules, hooks
  firing, the deploy, anything that needs PostgreSQL or the manager.
