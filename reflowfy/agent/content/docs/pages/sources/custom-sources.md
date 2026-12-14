# Custom Sources

> Online: https://reflowfy.dev/sources/custom-sources

When no built-in source fits (a paginated REST API, a queue, a file format, an internal service), write your own: a subclass of `BaseSource` in your project. It runs on workers exactly like a built-in source, with nothing to register.

## A complete example

A source that reads a paginated REST API, one job per page:

```python
# src/sources/paged_api.py
from typing import Any, Dict, Iterator, List, Optional

import httpx

from reflowfy import BaseSource, RetryConfig


class PagedApiSource(BaseSource):
    """One job per page of https://.../items?page=N."""

    secret_fields = ("token",)                          # hidden in API responses
    retry = RetryConfig(max_attempts=3, min_wait_seconds=2)  # retry a failed fetch

    def __init__(self, url: str, token: str, pages: int, page: Optional[int] = None):
        # config holds exactly the constructor's keyword arguments
        super().__init__({"url": url, "token": token, "pages": pages, "page": page})

    def split(self, runtime_params: Dict[str, Any]) -> Iterator["PagedApiSource"]:
        # On the manager. Cut only, never fetch the records here.
        c = self.config
        for page in range(1, c["pages"] + 1):
            yield PagedApiSource(c["url"], c["token"], c["pages"], page)

    def fetch(self, runtime_params: Dict[str, Any], limit: Optional[int] = None) -> List[Any]:
        # On the worker. Reads this job's page only.
        c = self.config
        response = httpx.get(
            c["url"],
            params={"page": c["page"] or 1},
            headers={"Authorization": f"Bearer {c['token']}"},
            timeout=30,
        )
        response.raise_for_status()
        return [{"data": item} for item in response.json()["items"]]  # wrap, like built-ins

    def health_check(self) -> bool:
        return True
```

Use it from a pipeline like any source, with the token passed as a secret:

```python
# src/pipelines/items.py
from reflowfy import AbstractPipeline, RuntimeParams, console_destination, secret
from sources.paged_api import PagedApiSource


class ItemsPipeline(AbstractPipeline[RuntimeParams]):
    name = "items"

    def define_source(self, runtime_params: RuntimeParams):
        return PagedApiSource("https://api.example.com/items", secret("ITEMS_API_TOKEN"), pages=20)

    def define_transformations(self, records, runtime_params):
        return []

    def define_destination(self, records, runtime_params):
        return console_destination()
```

## Registration and discovery

A concrete `BaseSource` subclass registers itself under its **class name** when the class is defined. Every service (API, manager, worker) imports your project's `src/sources/` (and `src/pipelines/`, `src/transformations/`, `src/destinations/`) at startup, so a worker can rebuild any job's source by its type name.

Keep class names unique across the project: if two classes share a name, jobs of either are rebuilt as the one defined last, and a `source_type_replaced` warning is logged.

## The methods

| Member | Required | Runs on | Role |
|---|---|---|---|
| `fetch(runtime_params, limit=None)` | yes | worker | Read this job's records |
| `health_check()` | yes | | Return `True` when the store is reachable. Required by the base class; a run does not call it (a failing `fetch` is what fails the job) |
| `split(runtime_params)` | no | manager | Yield one narrowed source per job. Default: the source itself, one job |
| `from_config(config)` (classmethod) | no | worker | Rebuild the source from its config. See below |
| `secret_fields` (class attribute) | no | | Config keys that hold credentials |
| `retry` (class attribute) or `.with_retry(...)` | no | worker | Retry a failed fetch. See [Retries](../operations/retries.md) |

`limit` is a cap used by previews and tests; honour it when you can.

`split()` and `fetch()` run in different processes, often on different machines. Whatever `split()` lists, `fetch()` must reach from every worker: a URL or a database, not a local path. A directory of files works only on a volume mounted at the same path on the manager and every worker.

`split()` runs on the manager while the run is planned. It must be cheap and must not read the records: a count, a listing, or arithmetic on known bounds. Each source it yields becomes one job message.

## What `fetch` may return

| Return | Meaning |
|---|---|
| a `list` | the records |
| a `tuple`, a generator or any other iterable | consumed into a list on the worker, so `yield` rows from a cursor works |
| `None` | an empty slice: the job completes with 0 records |

Anything else (a `dict`, a `str`, `bytes`, a coroutine) raises `SourceContractError` (exported from `reflowfy`), and the job fails without being retried, since it is a bug in the source:

```text
MySource.fetch returned dict; return a list of records (or yield them)
```

The framework does not wrap what a custom `fetch` returns. Built-in sources return `{"data": item}` and shared transformations, `value_field="data"` and `TypedRecord` assume that shape, so wrap your items the same way.

To drop the whole job from inside `fetch` (the slice turned out to have nothing to do), `raise SkipJob("why")`; see [Skipping records and jobs](../core-concepts/skipping.md).

## Async sources

For a fetch that awaits (an async HTTP client or database driver), subclass `AsyncSource` and implement `async def fetch_async` instead of `fetch`. The worker awaits it on its own event loop; `split()` stays synchronous.

```python
from typing import Any, Dict, Iterator, List, Optional

import httpx

from reflowfy import AsyncSource


class UsersSource(AsyncSource):
    def __init__(self, url: str, page: int = 1, pages: int = 1):
        super().__init__({"url": url, "page": page, "pages": pages})

    def split(self, runtime_params: Dict[str, Any]) -> Iterator["UsersSource"]:
        for page in range(1, self.config["pages"] + 1):
            yield UsersSource(self.config["url"], page, self.config["pages"])

    async def fetch_async(self, runtime_params: Dict[str, Any], limit: Optional[int] = None) -> List[Any]:
        async with httpx.AsyncClient(timeout=30) as client:
            response = await client.get(self.config["url"], params={"page": self.config["page"]})
            response.raise_for_status()
            return [{"data": item} for item in response.json()]

    def health_check(self) -> bool:
        return True
```

Open clients inside `fetch_async`, not at module level: `reflowfy test` and local mode run each job on a new event loop. A plain `BaseSource` whose `fetch` is an `async def` fails with `SourceContractError`.

## The config round trip

Only the source's type and `config` travel to the worker, which rebuilds the source with `from_config(config)`. The default:

- `cls(**config)` when `config` holds exactly the constructor's keyword arguments (as in the examples above), or
- `cls(config)` when your `__init__` keeps the base signature `__init__(self, config)`.

If your constructor takes something else, override `from_config`:

```python
class Window(BaseSource):
    def __init__(self, bounds: tuple):
        super().__init__({"lo": bounds[0], "hi": bounds[1]})

    @classmethod
    def from_config(cls, config):
        return cls((config["lo"], config["hi"]))

    def fetch(self, runtime_params, limit=None):
        ...

    def health_check(self):
        return True
```

When a run is planned, Reflowfy rebuilds the job's source the way a worker would (once per source class and set of config keys) and checks that it gets the same config back. If it cannot, planning stops with `SourceRoundTripError` (exported from `reflowfy`) instead of every job failing on the workers:

```text
Source Bad cannot be rebuilt on a worker from its config (TypeError: Bad.__init__() got an
unexpected keyword argument 'endpoint'). Bad.config must hold exactly its constructor's
keyword arguments, or Bad must override the classmethod from_config(cls, config).
```

The same check fails when the config is not JSON (keep to strings, numbers, booleans, `None`, lists and dicts) or the class is not registered under its name. Clients, connections and other live objects belong in private attributes created lazily in `fetch`, not in `config`.

## Credentials

Pass credentials with `secret("ENV_NAME")` and name their keys in `secret_fields`. The job message then carries `{"$secret": "ENV_NAME"}` instead of the value, each worker reads the variable from its own environment, and API responses show the field as `***`. A literal credential in a declared field logs a `literal_secret_serialized` warning when the run is planned. See [Secrets and API auth](../core-concepts/secrets-and-auth.md).

## Templates in the config

`self.resolve_parameters(runtime_params)` returns a copy of `config` with `{{ param }}` templates filled from the run's parameters, as the built-in sources do. It is optional: `define_source` already receives the parameters, and passing values to the constructor is usually clearer.

## Testing

`reflowfy.testing.run_pipeline("items")` plans and runs the pipeline in-process through the same code path as a worker, including the round-trip check. Calls to the outside world are replayed from a cassette or raise `UnmockedCallError`. Planning can be tested on its own, since `split()` does no I/O:

```python
assert [s.config["page"] for s in PagedApiSource("u", "t", pages=3).split({})] == [1, 2, 3]
```

A source with no outside calls runs end to end, split, round trip and fetch included:

```python
# example: runs as-is
from typing import Any, Dict, Iterator, List, Optional

from reflowfy import AbstractPipeline, BaseSource, RuntimeParams, console_destination
from reflowfy.testing import run_pipeline


class NumbersSource(BaseSource):
    def __init__(self, start: int, stop: int, per_job: int = 5):
        super().__init__({"start": start, "stop": stop, "per_job": per_job})

    def split(self, runtime_params: Dict[str, Any]) -> Iterator["NumbersSource"]:
        cfg = self.config
        for lo in range(cfg["start"], cfg["stop"], cfg["per_job"]):
            yield NumbersSource(lo, min(lo + cfg["per_job"], cfg["stop"]), cfg["per_job"])

    def fetch(self, runtime_params: Dict[str, Any], limit: Optional[int] = None) -> List[Any]:
        return [{"data": {"n": n}} for n in range(self.config["start"], self.config["stop"])]

    def health_check(self) -> bool:
        return True


# The worker's rebuild: cls(**config).
assert NumbersSource.from_config({"start": 0, "stop": 3, "per_job": 5}).fetch({}) == [
    {"data": {"n": 0}},
    {"data": {"n": 1}},
    {"data": {"n": 2}},
]


class NumbersPipeline(AbstractPipeline[RuntimeParams]):
    name = "doc_numbers"

    def define_source(self, runtime_params):
        return NumbersSource(0, 12, per_job=5)

    def define_transformations(self, records, runtime_params):
        return []

    def define_destination(self, records, runtime_params):
        return console_destination()


result = run_pipeline("doc_numbers")
assert len(result.jobs) == 3  # 0-4, 5-9, 10-11
assert [r["data"]["n"] for r in result.sent] == list(range(12))
```

See [Testing pipelines](../testing/testing-pipelines.md).

## Reusable configurations

If you only need a built-in source with your settings baked in, you don't need a class: a plain function returning `elastic_source(...)` or `sql_source(...)` is enough. `reflowfy new source <name>` scaffolds one. See [Sources](../core-concepts/sources.md#reusable-sources).

:::note Removed
`split_jobs` (planning that fetched records on the manager) is no longer called. A source that still defines it keeps working, but only `split()` and `fetch()` are used. The `@source("name")` decorator was removed too.
:::
