# Recipe: API to routed Kafka, daily, deduplicated

The shape most requests take: pull pages from a REST API, drop and reshape records, send each to a
topic chosen by a field plus an optional audit copy, run on a schedule, never resend a record. Copy it,
then change names, fields and URLs. Everything below runs offline in `pytest` through `run_pipeline`.

```python
# example: runs as-is
import datetime
import os
from typing import Any, Dict, Iterator, List, Optional

import httpx
from typing_extensions import Annotated, NotRequired

from reflowfy import (
    AbstractPipeline, BaseSource, JobRetryConfig, Param, Records, RetryConfig, RuntimeParams,
    ScheduledRun, SkipRecord, api_destination, destination, fan_out, kafka_destination,
    secret, transformation,
)
from reflowfy.testing import assert_ok, run_pipeline


class PagedApiSource(BaseSource):
    """One job per page. The token travels as a reference, never as a value."""

    secret_fields = ("token",)

    def __init__(self, url: str, token: Any, day: str, page: int = 1, pages: int = 3):
        super().__init__({"url": url, "token": token, "day": day, "page": page, "pages": pages})

    def split(self, runtime_params: Dict[str, Any]) -> Iterator["PagedApiSource"]:
        c = self.config
        for page in range(1, c["pages"] + 1):  # no network here: split only cuts
            yield PagedApiSource(c["url"], c["token"], c["day"], page, c["pages"])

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


@transformation("recipe_priced", per_record=True)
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


@destination("recipe_by_region", per_record=True)
def by_region(record, runtime_params):
    return kafka_destination(
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
        topic=topic_for(record["data"]["region"]),
        value_field="data",
        key="{data.id}",
    )


class OrdersToWarehouse(AbstractPipeline[OrdersParams]):
    name = "recipe_orders_to_warehouse"
    enable_duplicate_records = False
    dedup_key = staticmethod(lambda record, params: record["data"]["id"])  # records are wrapped
    job_retry = JobRetryConfig(max_retries=3, backoff_seconds=30)
    schedules = [ScheduledRun(name="daily", cron="0 2 * * *", params={})]

    def define_source(self, runtime_params: OrdersParams):
        day = runtime_params.get("day") or datetime.date.today().isoformat()
        source = PagedApiSource(
            os.getenv("SHOP_API_URL", "https://api.shop.example.com/v1/orders"),
            secret("SHOP_API_TOKEN"),
            day,
        )
        return source.with_retry(RetryConfig(max_attempts=3, min_wait_seconds=2))

    def define_transformations(self, records: Records, runtime_params: OrdersParams):
        return [priced]

    def define_destination(self, records: Records, runtime_params: OrdersParams):
        audit = api_destination(
            url="https://audit.example.com/orders/{data.id}", method="POST",
            per_record=True, body_field="data",
        )
        return fan_out(by_region, audit, optional=[audit])


os.environ.setdefault("SHOP_API_TOKEN", "test-token")  # secret() reads it when planning

orders = [
    {"id": 1, "status": "paid", "amount_cents": 1000, "region": "eu", "customer": {"email": "a@x"}},
    {"id": 2, "status": "paid", "amount_cents": 500, "region": "br", "customer": {}},
]
result = run_pipeline("recipe_orders_to_warehouse", records=orders)  # records= replaces the source
assert_ok(result)
assert [r["data"]["tax"] for r in result.sent] == [1.0]
assert result.skip_reasons == {"missing email": 1}

# Routing is not visible in result.sent (the capture replaces the destination): ask the router.
assert by_region().destination_for_record({"data": {"region": "eu"}}, {}).config["topic"] == "orders-eu"
assert topic_for("br") == "orders-other"

# Planning needs no network: three jobs, one per page.
assert [s.config["page"] for s in PagedApiSource("u", "t", "d").split({})] == [1, 2, 3]
```

## Why it is written this way

- **No built-in source pages a REST API**: write a `BaseSource`. `split()` yields one narrowed source per page (it must not fetch), `fetch()` reads that page. `id_based_api_source` is for one request per id, not paging.
- **A custom `fetch` is not wrapped for you.** Built-in sources yield `{"data": item}`; do the same so shared steps, `make_records` and `value_field="data"` all agree.
- **The token is `secret("ENV")` in the source config** and named in `secret_fields`. It serializes as a reference; each worker reads its own environment. `reflowfy test` fails with a clear `SecretError` if the variable is unset.
- **`dedup_key` as a string indexes the top-level record**: `dedup_key = "id"` would look up `record["id"]`, which does not exist on a wrapped record. Use the lambda to reach `record["data"]["id"]`. Dedup is claimed in Postgres, so neither `reflowfy test` nor `run_pipeline` exercises it.
- **A dynamic default (today) is not a `Param` default**, which is a fixed value. Leave the key `NotRequired` with no default and compute it in the hook.
- **Dict parameters** are given as JSON: `-p 'tax_rates={"eu": 0.2, "default": 0.1}'`.
- **Retries**: source `retry`, per-step `retry`, the destinations' own `retry_config`, and `job_retry` for a whole failed job. Bad data (`KeyError`, `ValueError`, `PermanentDestinationError`, validation errors) is never retried by default.
- **Optional audit**: `fan_out(..., optional=[audit])`. Pass the same instance to both places.
- **What the tests cannot see**: the Kafka topics, the audit calls, dedup and the schedule need a broker, Postgres and a manager. Say so in your report instead of claiming them verified.

# Recipe: pushed records, per-record lookup, per-record PUT, then a chained digest

Records are pushed in by the caller, each is enriched by an HTTP lookup, kept or dropped, written one
request per record, and when the whole run ends a second pipeline gets the total.

```python
import os

from reflowfy import (
    ExecutionSummary,
    Param,
    PushPipeline,
    RuntimeParams,
    SkipRecord,
    api_destination,
    job,
    run_pipeline,
    AbstractPipeline,
    console_destination,
)
from typing_extensions import Annotated, Required


class EnrichParams(RuntimeParams, total=False):
    pass


class EnrichCustomers(PushPipeline[EnrichParams]):
    name = "enrich_customers"
    records_per_job = 50  # default 100

    def define_transformations(self, records, runtime_params):
        return [RiskScore]  # the class from `transformations`: pushed records are raw dicts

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
        yield job([{"sent": runtime_params["sent"]}])

    def define_transformations(self, records, runtime_params):
        return []

    def define_destination(self, records, runtime_params):
        return api_destination(
            url="https://crm.example.com/digests",
            method="POST",
            body={"sent": runtime_params["sent"]},  # one request per job, body verbatim
        )
```

Notes: pushed records are raw (`record["id"]`, not `record["data"]["id"]`). Trigger it with `-p 'records=[{"id": 1, "email": "a@x"}]'` in `reflowfy test`, or `{"records": [...]}` to `/run`. Test the steps with `apply_transformation` and `mock_http`; the PUTs, the 4xx/5xx retry rules and the chain only happen with Kafka, Postgres and the manager running.
