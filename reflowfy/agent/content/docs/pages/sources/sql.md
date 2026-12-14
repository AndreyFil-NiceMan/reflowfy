# SQL Source

> Online: https://reflowfy.dev/sources/sql

`sql_source` runs a SQL query against any database SQLAlchemy supports (PostgreSQL, MySQL, SQLite...). With `id_column` the run is cut into id ranges that workers read in parallel; without it the run is one job.

## Import

```python
from reflowfy import sql_source
```

## Configuration

| Parameter | Type | Default | Description |
|---|---|---|---|
| `connection_url` | `str` | required | SQLAlchemy URL. Pass it as `secret("ENV")` to keep the password out of job messages |
| `query` | `str` | required | The query. A template: `{{ value }}` is a bound parameter, `{{ name \| ident }}` an identifier |
| `id_column` | `str` | `None` | Integer column to cut the run into id ranges. Must be a plain identifier |
| `batch_size` | `int` | `1000` | Width of each id range (ids, not rows) |
| `params` | `dict` | `None` | Values for hand-written `:name` binds in the query |
| `retry` | `RetryConfig` | `None` | Retry a failed fetch inside the job. See [Retries](../operations/retries.md) |
| `**engine_kwargs` | | | Passed to `sqlalchemy.create_engine` (`pool_pre_ping=True` is set unless you override it) |

Each row becomes one record, `{"data": {column: value, ...}}`.

**Column values arrive as JSON types.** A fetched record is made JSON-safe before any step sees it, and a value that is not a JSON type becomes its `str()`. A `date` arrives as `"2026-01-02"`, a `datetime` as `"2026-01-02 03:04:00"` (a space, not `T`), and a PostgreSQL `NUMERIC`/`DECIMAL` as a string such as `"12.50"`. Declare those fields as `str` in a [record type](../core-concepts/pipelines/typed-records.md), since `amount: float` would reject every row. Alternatively, cast in the query (`amount::float8`, `to_char(issued_on, 'YYYY-MM-DD')`) or convert in a step.

`batch_size` counts ids, not rows: for jobs of an exact row count, plan them yourself with `define_jobs`.

`time_column` is accepted but not used: time windows are not planned. Cut by `id_column`, or plan the jobs yourself with `define_jobs` (see [Sources](../core-concepts/sources.md#owning-the-cut-define_jobs)).

## Example

```python
from reflowfy import AbstractPipeline, RuntimeParams, console_destination, secret, sql_source


class UsersPipeline(AbstractPipeline[RuntimeParams]):
    name = "users_pipeline"

    def define_source(self, runtime_params: RuntimeParams):
        return sql_source(
            connection_url=secret("USERS_DB_URL"),
            query="SELECT id, name, email FROM users WHERE active = true",
            id_column="id",
            batch_size=500,
        )

    def define_transformations(self, records, runtime_params):
        return []

    def define_destination(self, records, runtime_params):
        return console_destination()
```

## How a run is cut into jobs

- **With `id_column`**, the manager runs `SELECT MIN(id), MAX(id)` over your query and plans one job per range `[lo, lo + batch_size)` up to the maximum. Each job runs your query wrapped in `WHERE id >= :lo AND id < :hi`. `batch_size` is a range width, so sparse ids give smaller jobs (and a range with no rows is a job that reads nothing). An empty result plans no jobs.
- **Without `id_column`**, the run is one job that reads the whole result. The manager first checks that the query returns at least one row, so an empty result plans no jobs.

Planning reads no rows beyond that. One trailing `;` in the query is dropped so it can be wrapped.

## Query templates: values are bound

Templates are filled from the run's parameters, defaults applied: `{{ day }}` reads `runtime_params["day"]`, so declare it in the params TypedDict. Every `{{ expr }}` in the query becomes a **bind parameter**: its value is sent to the database beside the SQL, never pasted into it. That makes the template safe against SQL injection, and it means a value is written **unquoted**:

Compare typed values in a way your database understands. `d >= {{ day }}::timestamp` below is PostgreSQL. On a database that stores dates as ISO text (SQLite), compare the string directly: `issued_on >= {{ since }}`.

```python
from typing import List

from typing_extensions import Annotated, NotRequired

from reflowfy import AbstractPipeline, Param, RuntimeParams, console_destination, secret, sql_source


class EventsParams(RuntimeParams, total=False):
    day: Annotated[NotRequired[str], Param("first day, YYYY-MM-DD", default="2026-01-01")]
    kinds: Annotated[NotRequired[List[str]], Param("event kinds", default=["click", "view"])]
    table: Annotated[NotRequired[str], Param("table to read", default="events")]


class EventsPipeline(AbstractPipeline[EventsParams]):
    name = "events"

    def define_source(self, runtime_params: EventsParams):
        return sql_source(
            connection_url=secret("EVENTS_DB_URL"),
            query="""
                SELECT * FROM {{ table | ident }}
                WHERE created_at >= {{ day }}::timestamp
                  AND kind IN {{ kinds }}
            """,
            id_column="id",
            batch_size=10_000,
        )

    def define_transformations(self, records, runtime_params):
        return []

    def define_destination(self, records, runtime_params):
        return console_destination()
```

| You write | What it means |
|---|---|
| `x = {{ value }}` | A bound value |
| `d >= {{ day }}::timestamp` | A bound value with a cast |
| `id IN {{ ids }}` or `id IN ({{ ids }})` | A list or tuple becomes an expanding bind: one parameter per item |
| `name LIKE '%' \|\| {{ q }} \|\| '%'` | Build a string around a value in SQL, or build the whole string in the parameter |
| `FROM {{ table \| ident }}` | An identifier (table, column, schema), spliced in after validation: only `[A-Za-z_][A-Za-z0-9_.]*` is accepted |
| `-- {{ x }}` | A value inside a comment is dropped |

The template is checked before anything runs, and these raise `SqlTemplateError` (exported from `reflowfy`):

- a value inside a string literal: `'{{ x }}'`. The quoted form was removed; write `{{ x }}` unquoted;
- a plain `{{ x }}` in identifier position: after `FROM`, `JOIN`, `INTO`, `UPDATE`, `TABLE`, `BY` or `AS`, next to a `.`, or inside `"..."`. Use `{{ x | ident }}`;
- a parameter the query uses but the run does not set;
- an `| ident` value that is not an identifier.

Error messages show the template as `{{ … }}`, never the value.

:::caution Behaviour change
Older versions substituted template values as text, so `'{{ status }}'` was the documented style. Such queries now raise `SqlTemplateError`: remove the quotes, and add `| ident` to any template that names a table or column.
:::

## Hand-written binds: `params=`

You can also write SQLAlchemy `:name` binds yourself and pass their values in `params`. A list or tuple value is an expanding bind here too:

```python
sql_source(
    connection_url=secret("ORDERS_DB_URL"),
    query="SELECT * FROM orders WHERE region = :region AND status IN :statuses",
    params={"region": "eu", "statuses": ["paid", "shipped"]},
)
```

Don't name a parameter `reflowfy_p0`, `reflowfy_p1`...: those names are taken by template values.

Every bound value travels with each job, so a worker runs exactly the statement the manager planned, without needing the run's parameters again.

## Queries in files

Keep long queries in the project's `queries/` folder and load them with `self.load_query(...)`; they are templates like an inline query:

```python
def define_source(self, runtime_params):
    return sql_source(connection_url=secret("EVENTS_DB_URL"), query=self.load_query("events_by_day.sql"))
```

## Connection URL formats

```text
# PostgreSQL
postgresql://user:password@host:5432/database

# MySQL
mysql+pymysql://user:password@host:3306/database

# SQLite (local testing)
sqlite:///path/to/db.sqlite3
```

PostgreSQL works out of the box (`psycopg2` ships with Reflowfy); for other databases add their driver (`pymysql`...) to your project. In API responses the password in a connection URL is shown as `***`; see [Secrets and API auth](../core-concepts/secrets-and-auth.md).

## Errors and health check

A failed query raises `SourceError` (retried by `retry=` and by `job_retry` by default); a bad template raises `SqlTemplateError`, which is never retried. `health_check()` runs `SELECT 1`.
