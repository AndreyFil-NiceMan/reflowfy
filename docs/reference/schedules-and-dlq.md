# Schedules and the DLQ (runs for later)

## Scheduling and deferred runs

- **`schedules = [ScheduledRun(name, cron, params)]`:** several named 5-field cron triggers per pipeline, each with its own params. Names must be unique and cron valid, or the class fails to define.
- **Pause and resume:** `POST /schedules/{pipeline}/pause` and `/resume`, or `/schedules/{pipeline}/{schedule}/pause` and `/resume`, with an optional `{"reason": ...}`. The flag is `paused`, separate from `enabled`, so a restart does not undo a pause. A manual `/run` still works on a paused schedule. Resume sets `next_run_at` to the next cron time from now.
- **Inspect:** `GET /schedules`, `/schedules/{pipeline}`, `/schedules/{pipeline}/stats`, `/archive/jobs`.
- **DLQ queue ("run this later"):** despite the name, nothing fills it automatically. `POST /dlq/schedule` queues runtime params for a pipeline to run when due. Due jobs of one pipeline are grouped by identical params, one execution per distinct set. Manage with `GET /dlq/jobs`, `GET /dlq/jobs/{id}`, `DELETE /dlq/jobs/{id}`, `POST /dlq/jobs/{id}/dispatch`, `POST /dlq/pipelines/{name}/dispatch`. Statuses: `pending`, `completed`, `cancelled`. With `compact=true`, `GET /dlq/jobs` and `/archive/jobs` give pushed records as their number (`{"count": 1000}`), as an execution's `runtime_params` do; the route of one run has them all.
- The cron scheduler and DLQ both start runs through the same stage-then-commit path as `/run`, so a crash cannot start a run while its row still looks due.
