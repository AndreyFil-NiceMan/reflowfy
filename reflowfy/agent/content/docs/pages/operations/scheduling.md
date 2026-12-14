# Scheduling

> Online: https://reflowfy.dev/operations/scheduling

Reflowfy can start runs on its own in two ways:

- **Cron schedules** declared on a pipeline class: run this pipeline every day at 02:00 with these params.
- **The DLQ queue**: run this pipeline once, later, with these params.

Both live on the manager and start ordinary executions, which you control like any other run (see [Executions](./executions.md)).

## Cron schedules

Declare `schedules` on the pipeline: a list of `ScheduledRun`, each with a unique name, a 5-field cron expression and its own params.

```python
from reflowfy import AbstractPipeline, RuntimeParams, ScheduledRun


class ReportParams(RuntimeParams, total=False):
    scope: str


class DailyReport(AbstractPipeline[ReportParams]):
    name = "daily_report"
    schedules = [
        ScheduledRun(name="morning", cron="0 6 * * *", params={"scope": "fast"}),
        ScheduledRun(name="nightly", cron="30 1 * * *", params={"scope": "full"}),
    ]
    ...
```

| Field | Description |
|-------|-------------|
| `name` | Unique per pipeline. Shows in logs and in the execution id (`sched-<name>-<hex>`). |
| `cron` | 5-field cron: minute, hour, day of month, month, day of week. |
| `params` | The runtime params of each run, validated like a `/run` request. |

How schedules behave:

- **Times are UTC.** For 02:00 local time, convert it.
- Schedules are validated when the class is defined: a duplicate name or an invalid cron expression raises immediately.
- On startup the manager syncs the declared schedules to the database: new ones are added, a changed cron expression recomputes the next run, a schedule no longer in the code is disabled.
- The scheduler polls every `PIPELINE_SCHEDULER_POLL_INTERVAL_SECONDS` (default `30`). A schedule that came due while the manager was down fires **once** on the next poll; missed ticks are not replayed.
- Runs may **overlap**: a new tick fires even if the previous run of the same pipeline is still going.
- A run that cannot start (the params are no longer valid, the pipeline is gone) is logged as `schedule_trigger_error`, and the schedule still moves on to its next time.
- A manual `/run` of a scheduled pipeline pushes the next scheduled run out by one interval.

### Pausing and resuming

| Route | Effect |
|-------|--------|
| `POST /schedules/{pipeline}/pause` | Pause every schedule of the pipeline. Optional body `{"reason": "..."}`. |
| `POST /schedules/{pipeline}/resume` | Resume them. |
| `POST /schedules/{pipeline}/{schedule}/pause` | Pause one named schedule. |
| `POST /schedules/{pipeline}/{schedule}/resume` | Resume one named schedule. |
| `GET /schedules`, `GET /schedules/{pipeline}` | List schedules with their `paused` state and next run time. |
| `GET /schedules/{pipeline}/stats` | Execution history counts for a scheduled pipeline (manager only). |

These routes exist on both the manager and the public API service (which forwards them to the manager with the API token).

```bash
curl -X POST http://localhost:8000/schedules/daily_report/nightly/pause \
  -H "Content-Type: application/json" \
  -d '{"reason": "warehouse migration"}'

curl -X POST http://localhost:8000/schedules/daily_report/resume
```

- A pause **survives restarts and redeploys**. The manager logs `schedule_still_paused` at startup for each declared schedule that is still paused, so a forgotten pause does not look like a broken scheduler.
- Pausing a schedule that is already paused changes nothing; the response's `changed` lists the schedules this call actually paused or resumed.
- On resume, the next run is the next cron time **from now**, so a schedule paused past its time does not fire immediately.
- A paused pipeline can still be run manually with `/run`.

## The DLQ: "run this later"

Despite the name, the DLQ is **not a failure sink**: nothing is put there automatically when a job fails. It is a queue of deferred runs: "run pipeline X with these params in N minutes". For failed jobs use [`job_retry`](./retries.md) or [`/retry-failed`](./executions.md#controlling-a-run).

Schedule a deferred run on the manager:

```bash
curl -X POST http://localhost:8001/dlq/schedule \
  -H "Content-Type: application/json" \
  -d '{
        "pipeline_name": "orders_sync",
        "job_payload": {"region": "eu"},
        "delay_minutes": 30
      }'
```

| Field | Description |
|-------|-------------|
| `pipeline_name` | The pipeline to run. An unregistered pipeline answers `404`. |
| `job_payload` | The **runtime params** of the run. |
| `delay_minutes` | When to run it. Defaults to `DLQ_DEFAULT_DELAY_MINUTES` (60). |

When the entry is due, the DLQ scheduler starts an ordinary execution with those params and marks the entry `completed`. Due entries of the same pipeline with identical params become one execution; different params get one execution each. If the run cannot be started, the entry is retried with a backoff, and after `DLQ_MAX_RETRIES` (5) attempts it is moved to the archive.

| Route (manager) | Purpose |
|-----------------|---------|
| `POST /dlq/schedule` | Add an entry. |
| `GET /dlq/jobs?pipeline_name=&status_filter=&limit=&offset=` | List entries. |
| `GET /dlq/jobs/{id}` | One entry. |
| `DELETE /dlq/jobs/{id}` | Cancel a `pending` entry (`400` if it already ran). |
| `POST /dlq/jobs/{id}/dispatch` | Run one entry now. |
| `POST /dlq/pipelines/{name}/dispatch` | Run all pending entries of a pipeline now; returns the `execution_ids`. |
| `GET /archive/jobs`, `GET /archive/jobs/{id}` | Entries that ran out of attempts. |
| `GET /stats/dlq` | Counts. |

Entry states are `pending`, `completed` and `cancelled`.

## Environment variables

| Variable | Default | Description |
|----------|---------|-------------|
| `PIPELINE_SCHEDULER_POLL_INTERVAL_SECONDS` | `30` | How often cron schedules are checked. |
| `DLQ_POLL_INTERVAL_SECONDS` | `900` | How often due DLQ entries are checked. |
| `DLQ_DEFAULT_DELAY_MINUTES` | `60` | Delay when `delay_minutes` is omitted. |
| `DLQ_MAX_RETRIES` | `5` | Start attempts before a DLQ entry is archived. |

## Observability

- Schedules: `schedule_trigger`, `schedule_dispatched`, `schedule_trigger_error`, `schedule_paused`, `schedule_resumed`, `schedule_still_paused`.
- DLQ: `dlq_scheduled`, `dlq_dispatched`, `dlq_rescheduled`, `dlq_archived`, `dlq_cancelled`; the gauge `reflowfy_dlq_depth`.

Logs carry the pipeline and schedule names, never parameter values or the pause reason.
