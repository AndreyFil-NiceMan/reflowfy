# Plan: a SQL destination

Status: draft

## The request

Not asked for yet: this is the trial of the planning workflow. It comes from the list of features
Reflowfy lacks, where it reads "SQL + Elasticsearch destinations". This plan takes the SQL half.
The user's words about planning: "I want it to conclude the features in my framework, user story
and so on".

## The user story

As a data engineer, I want a pipeline to write its records into a table of my database, so that
reports and other services read them there. A second run over the same day must correct the rows,
not add them again.

Today: Reflowfy reads from SQL but does not write to it. About 40 lines of an own `BaseDestination`
do it, and each author meets the same traps alone: rows added twice by a job that runs again,
deadlocks between jobs, record values in error messages.

What it does not do: an order deleted at the source stays in the table.

## What the user writes and sees

```sql
CREATE TABLE sales.orders (order_id bigint PRIMARY KEY, total numeric NOT NULL, paid_at timestamptz);
```

```python
from reflowfy import AbstractPipeline, RuntimeParams, elastic_source, secret, sql_destination, transformation


class DayParams(RuntimeParams):
    day: str


@transformation(per_record=True)
def to_row(record, runtime_params):
    order = record["data"]
    return {"order_id": order["id"], "total": order["total"], "paid_at": order["paid_at"]}


class OrdersToWarehouse(AbstractPipeline[DayParams]):
    name = "orders_to_warehouse"

    def define_source(self, runtime_params):
        return elastic_source(
            url=secret("ELASTIC_URL"), index="orders",
            base_query={"query": {"range": {"paid_at": {"gte": "{{ day }}", "lt": "{{ day }}||+1d"}}}},
        )

    def define_transformations(self, records, runtime_params):
        return [to_row]

    def define_destination(self, records, runtime_params):
        return sql_destination(
            connection_url=secret("WAREHOUSE_URL"),
            table="sales.orders",
            key_columns="order_id",     # a row with this order_id is updated, else added
        )
```

A table copied from another database needs no step: `sql_source` gives `{"data": {…}}`, so
`sql_destination(…, key_columns=["tenant", "id"], value_field="data")`.

| Option | Type, default | Meaning |
|---|---|---|
| `connection_url` | str, required | The same URL `sql_source` takes; TLS settings go in it (`?sslmode=require`). |
| `table` | str, required | `table` or `schema.table`, an existing table. Plain text, no template; another table per record is `@destination(per_record=True)`. Written as in SQL: `Orders` is `orders`. Fields and `key_columns` must match the column's name exactly. |
| `key_columns` | str, list of str or `None`, **required** | The columns of a unique index. A row that has these values is updated. `None` always adds: a second run adds its rows again, and so does a job that runs again (see Retries). |
| `value_field` | str, `None` | Write `record["data"]`, not the whole record; `key_columns` are looked up in it. |
| `timeout` | float, 30 | Seconds to connect, and for each statement. |
| `retry_config` | `RetryConfig`, 3 attempts | As in every destination. |

- **A record is a row**, its fields are the columns, and all records of a job (of a part, when it is parked) have the same fields.
  Columns no record has get their default in a new row and stay as they are in an updated one. A
  column that is NOT NULL and has no default must always be there, also for an update.
- A dict or a list goes into a JSON column; None is NULL, also there. Dates may be Python values or
  ISO text. Other text is not turned into numbers or booleans.
- **One transaction per job**: all of its rows or none. Only a job that is parked by a record rate
  limit writes in parts, each of them whole.
- Two records with the same key in a job: the later one stays; keys are compared as the column's type, so `1` and `"1"` are one. In two jobs: the one written last,
  which after a retry can be the older data.
- PostgreSQL. SQLite too, for tests and local runs. Any other database is refused.

| Mistake | What they are told |
|---|---|
| Another database | `sql_destination writes to PostgreSQL (and SQLite for tests), not to mysql` |
| `key_columns="{order_id}"` | `key_columns= takes column names, not a template` |
| `table="a.b.c"` | `table= is a table or schema.table, got 3 names` |
| The table is not there | `sales.orders does not exist in this database, or this user may not see it` |
| No unique index | `key_columns=['order_id'] needs a unique index on sales.orders(order_id)` |
| A field that is no column | `record 3 of 200: totl is no column of sales.orders (order_id, total, paid_at)`; for `data`: `… did you mean value_field="data"?` |
| Different fields | `record 3 of 200 lacks total, which record 1 has: all records of a job need the same fields (None is fine)` |
| No key, or None in it | `record 3 of 200 has no order_id, which is in key_columns=` |
| The database refuses a value | `sales.orders refused a row: NotNullViolation (23502), column total` |
| Text in a number column | `sales.orders refused a row: InvalidTextRepresentation (22P02)`; PostgreSQL names no column here |
| No rights, wrong password | `… InsufficientPrivilege (42501)`; `could not connect to warehouse:5432/dwh: wrong user or password` |

All but the connection errors are final: the job fails at once. No message holds a value: the
database's own text is never quoted, only its error's name, code, column and constraint, and it is not kept as the cause (`from None`).

## How it fits what is there

| Feature | Answer | What happens |
|---|---|---|
| Sources and cutting into jobs | works | Any source. Jobs write side by side; each sorts its rows by key, so that two jobs with the same keys do not deadlock. |
| Transformations | works | The last step makes the row. Dates, decimals and UUIDs may stay Python values. |
| Destinations and fan-out | works | In a list, `fan_out`, optional, or chosen per record. `check_records`, which runs before the first send of any, reads the table's columns and unique indexes once per worker (a plain dictionary, by connection and table) and compares every record: a missing table, index or column fails the job, for good, before the others are written. Partial, expression and deferrable indexes do not count. An optional destination fails alone, in its send. The health check only asks for the connection. What only the database can see (a NULL, a wrong value) fails in the send, when the others may have written. |
| Retries | works | A failed transaction is rolled back; lost connections, deadlocks and timeouts are tried again. **Without `key_columns` rows are added twice** when a job runs again after its commit: the worker died before saving the job, another destination of the fan-out failed, the commit's answer was lost, `job_retry` or "Retry failed" after either, and a parked job that lost its worker in the middle of a part. With them, never. |
| Rate limits and parking | works | `record_pacing = "batch"`: the job waits for its tokens and writes once. A long wait parks the job and writes in parts, as for S3. A job with dates or decimals in saved steps cannot be parked and waits in its worker, as today. |
| Duplicate protection | does not work | Not together with `key_columns`: it drops a record it saw in the last 24 hours, so a total that goes 10, 12, 10 stays 12. It is not needed there either. With `dedup_key` every correction is dropped. The worker and `reflowfy test` warn (`sql_dedup_keeps_old_rows`) for such a pipeline and the docs say why. With `key_columns=None` it keeps two runs from adding the same record, but not a job that runs again after its commit. The identity is the URL without its passwords, but with its other settings (`search_path`, `host`), the table and `value_field`. |
| Stopping and retrying a run | works | Stopping lets a job finish. A job that is cut off (its time is up, a sibling in the fan-out failed) rolls back: the write runs in a thread, which looks at a flag before it commits, as IBM MQ's does. |
| DLQ | not affected | It starts runs and knows no destination. |
| Schedules | not affected | They start runs and know no destination. |
| Pipelines that start pipelines | works | A child starts after the rows are committed. In `reflowfy test` it runs before, as with every destination. |
| Secrets | works | `secret()` in the URL; the engine has `hide_parameters=True`; messages as above. |
| `reflowfy test` and the testing toolkit | works | `--dry-run` does not connect: it checks keys and equal fields, not column names, and says so. A real test writes real rows: use a test database. A replayed test refuses the connection with the usual message. |
| Local and distributed mode | works | The same code. The docs say SQLite is not for distributed mode: each worker would write a file of its own. |
| HTTP API | not affected | It names a destination by its class, as it does the others. |
| Web console | works | Shows "SQL database" with the general icon: the console is not told which one. |
| Logs, metrics and history | works | `sql_batch_written` (table, added or updated, rows). Job stats and metrics as for every destination. |
| Deploy and upgrade | works | No new dependency. One engine per URL and `timeout` in a worker, with at most 16 connections, one per table written at once; twenty workers with one table: 20. |
| The docs site | works | A page `destinations/sql.md`, the sidebar, and `docs/reference/destinations.md`. |

In the code: `destinations/sql.py` on `ConnectedDestination`. The checks of names and the
connection settings it shares with `sql_source` move to `core/`, as `core/s3_settings.py` did.
A field that is no column makes it read the table once more first: a migration may have added it.

## What is left out

- Creating or changing tables: easy to do by accident and hard to undo.
- MySQL, Oracle and SQL Server: each needs its own statement and a real server to test on.
- Updating some columns of a row whose required columns the record lacks: the database refuses it.
- Deleting rows, own SQL statements, "keep the newest", bulk loading (`COPY`).
- The Elasticsearch destination: a plan of its own.

## What changes for existing users

Nothing. A new name in `reflowfy`; no setting, no database change, no change to a message between
services. Workers must be on the new version before a pipeline uses it.

## How we know it is done

1. The story: a second run of the day updates the rows, on PostgreSQL. (e2e)
2. Dict, list, date, ISO text, decimal and None arrive as the column's type; `value_field`. (e2e)
3. A job that fails half way, or is cut off before its commit, leaves no row. (unit, SQLite)
4. The later of two records with one key stays, also for `1` and `"1"`; a record that is only its key is added once. (unit)
5. Each mistake of the table gives its message, once; none, no log line and no stored traceback holds a value. (unit; the database's own errors e2e)
6. In a fan-out, a field that is no column or a missing table leaves the other destination unwritten, also in a worker's second job; an optional one with a missing table fails alone. (unit)
7. A cut connection is replaced and the job goes through; a refused row is not tried again. (e2e, unit)
8. Two jobs that write the same keys in opposite order both finish. (e2e)
9. `key_columns=None` with a job that runs again after its commit adds twice, and duplicate protection tells two databases, hosts and `search_path`s apart but not two passwords. (unit)
10. Duplicate protection together with `key_columns` logs the warning. (unit)
11. A parked job goes on with the rest of its rows. (e2e)
12. A column added while the worker runs is found. (unit)

## The steps

1. The checks of names and the connection settings of `sql_source` move to `core/`; nothing changes for users.
2. `destinations/sql.py`: rows into a table in one transaction, with `key_columns` and `value_field`; not exported
   yet (promises 1 to 4, 8 and 12).
3. The mistakes and their messages, the check before a fan-out sends, retries (promises 5 to 7).
4. Parking, duplicate protection and its warning (promises 9 to 11); the export, the docs page and
   `docs/reference/destinations.md`, so a user meets it whole.

## Questions for the user

1. **Do you want this feature now?** (a) Yes, build it (recommended if you or your users write to
   PostgreSQL). (b) Only a docs page with the 40-line recipe: nearly free, but everyone meets the
   traps alone. (c) The Elasticsearch destination first.
2. **Must everyone say what happens to a row that is there?** (a) Yes: `key_columns` is required,
   and `None` means "always add", also in a second run (recommended: nobody doubles their rows by forgetting it). (b) It
   may be left out, and then rows are added: shorter, and the mistake shows late.
3. **Which databases?** (a) PostgreSQL, with SQLite for tests (recommended). (b) MySQL too: more
   code, and a MySQL container in every e2e run.

4. **The expert's last two findings** were mended after the last round (see below). (a) Go on: they
   have a promise and a test each (recommended). (b) One more reading first.

## What the readers found

Round 1: all three sent it back, 15 blockers, about ten different ones. The example did not run.
Rows were said to be added twice in one rare case; there are four. Partial updates were promised that the
database refuses. Another database with the same table counted as a duplicate, and records would
have been lost. A cut-off job could still commit. Database errors showed record values. None in a
key added rows on every run. The console was promised an icon it cannot know. All changed above;
`key_columns` became required, other databases were dropped.

Round 2: the user and the skeptic passed it. The expert found two more, both in what round 1 had
changed: from a worker's second job on, a misspelt field would have been seen only after the other
destination was written; and two schemas chosen in the URL counted as one place, so records would
have been dropped as duplicates. Both changed as the expert proposed; there is no third round, so
nobody has read these two changes again. The review of the code checks them (promises 6 and 9).

- user: pass
- expert: open: two blockers mended as proposed, not read again; accept them, or have them read once more?
- skeptic: pass
