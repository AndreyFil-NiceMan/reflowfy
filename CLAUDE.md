# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

Reflowfy is a horizontally scalable data movement and transformation framework. Users define pipelines that fetch from **sources** (Elastic, SQL, HTTP API, S3), apply **transformations**, and write to **destinations** (Kafka, RabbitMQ, IBM MQ, HTTP API, S3, Console). Work is sharded into independent **jobs** dispatched over Kafka and processed by a pool of workers, with PostgreSQL as the source of truth for execution state. It is also distributed as a `pip` package with a CLI (`reflowfy`) used to scaffold, run, and deploy user projects.

## Commands

This project uses **uv**. Prefix Python commands with `uv run`.

```bash
# Unit tests (no services required). pytest/pytest-cov live in the `dev` EXTRA,
# not the dev dependency group, so a plain `uv sync` leaves them out.
uv sync --all-extras
uv run pytest tests/unit/ -v
uv run pytest tests/unit/ --cov     # line+branch; fails under [tool.coverage.report]
                                    # fail_under (99) — CI (.github/workflows/tests.yml)
                                    # runs ruff, pyright, mypy and this on every PR
uv run pytest tests/unit/test_api_destination.py::TestClassName::test_name -v   # single test
uv run pytest tests/cli -n auto     # the `reflowfy` command as a subprocess in a project made
                                    # by `reflowfy init` (~1 min on 4 cores with -n auto,
                                    # ~3 min serial; no services; CI runs it).
                                    # Uses the venv's entry point, else (CI, or
                                    # REFLOWFY_CLI_FROM_SOURCE=1) `python -m reflowfy.cli.main`
                                    # with only reflowfy's packages on PYTHONPATH.
                                    # In-process CLI tests are tests/unit/test_cli_*.py; their
                                    # conftest fakes `shutil.which` for docker/kubectl/helm
                                    # (mark a test `real_tools` to opt out).

# E2E tests (build wheel, spin up full Docker stack, run, teardown)
./scripts/run_e2e_tests.sh                 # all suites
./scripts/run_e2e_tests.sh sources         # sources | destinations | dx | schedule | cli
                                           # (cli = tests/e2e/cli: `reflowfy test` against the
                                           # real services, `build`, `run -d`)
./scripts/run_e2e_tests.sh --no-docker     # assume services already running
./scripts/run_e2e_tests.sh --keep-docker   # leave Docker up after tests
./scripts/run_e2e_tests.sh --test-file tests/e2e/test_dlq.py
                                           # prints per-step timings at the end;
                                           # E2E_TIMINGS_FILE=<path> appends them as TSV

# E2E dev stack: stays up between runs, for the edit-and-rerun loop. Runs the repo's
# reflowfy/ and tests/ by bind mount on a dependency-only image (rebuilt only when
# uv.lock changes); each `test` resets Postgres, Kafka topics, ES indices and the mocks.
# Skips what only the full run tests (wheel, scaffolded Dockerfiles, image builds),
# so the e2e gate keeps using run_e2e_tests.sh. Shares e2e_workspace/,
# the container names and the lock with it. Shared steps: scripts/e2e_lib.sh.
./scripts/e2e_dev.sh up                    # start / bring up to date (idempotent)
./scripts/e2e_dev.sh test                  # reset + all of tests/e2e/ in three phases (~105 s,
                                           # was 235): parallel by file (-n E2E_XDIST, 6), then the
                                           # tests that count the mock /webhook, then the two that
                                           # restart a service (markers in tests/e2e/conftest.py)
./scripts/e2e_dev.sh test destinations     # a suite name, or any pytest args
./scripts/e2e_dev.sh test dist             # tests/e2e_distributed (not chaos) over Kafka + six workers
                                           # (worker..worker-6, one per reflow.jobs partition), tests
                                           # --dist load at -n 12 (E2E_DIST_XDIST); <2 min, was 13;
                                           # switches the stack to distributed mode (`up --local` back)
./scripts/e2e_dev.sh test chaos            # the -m chaos tests (docker restart/kill commands preset)
./scripts/e2e_dev.sh reload | reset | status | down [--purge]
# Kafka topics are reset/created through aiokafka's admin API (scripts/e2e_kafka.py), not
# a kafka-topics JVM per call. Builds behind a TLS-intercepting proxy: E2E_PYTHON_IMAGE (below).

# Lint / format / type-check (line-length 100; mypy strict; pyright strict)
uv run ruff check reflowfy/
uv run black reflowfy/
uv run mypy reflowfy/       # CLEAN (0 errors, strict) since 2026-11-18, and run by CI.
                            # Keep it at zero. aiokafka has no types
                            # ([[tool.mypy.overrides]]). `redundant-cast` is disabled in [tool.mypy]: mypy and
                            # pyright disagree about isinstance-narrowed Any, and the
                            # casts are load-bearing for pyright.
uv run pyright              # config in [tool.pyright]; covers reflowfy/, pipelines/
                            # and tests/e2e/test_pipelines/. CLEAN (0 errors) — the
                            # reportUnknown* rules are ON (they were suppressed
                            # repo-wide until 2026-08-18). Keep it at zero.
                            # NOTE: pyright must resolve the venv or it reports
                            # ~2200 phantom errors (unresolved imports make every
                            # downstream type Unknown). If it does not pick up
                            # .venv automatically — e.g. in a git worktree — pass
                            # `--pythonpath /path/to/.venv/bin/python`.
uvx basedpyright            # also clean; stricter superset, useful as a second opinion

# Run the full local stack via the CLI (Docker Compose under the hood)
uv run python -m reflowfy.cli.main run --build        # add -d/--detach to background
uv run python -m reflowfy.cli.main check              # kubectl get pods — cluster health only,
                                                     # NOT local pipeline validation
uv run python -m reflowfy.cli.main validate           # import the project as the services do;
                                                     # exit 1 on a file that fails to import, a
                                                     # pipeline that fails to construct, or two
                                                     # pipelines with one name (CI check)
uv run python -m reflowfy.cli.main test <pipeline>    # run one pipeline locally, no Docker
                                                     # -v/-vv, -p k=v, --no-input, --json, --dry-run

# Build the wheel
uv run python -m build
```

`pytest` runs in `asyncio_mode = auto` — async test functions need no decorator.

## Feature gates (enforced by hooks)

The files a change touches pick its **lane**, and the lane its gates (`feature_gate.py status`
prints it; only the user lowers it, `REFLOWFY_GATE_LANE`): *none* (Markdown), *small* (tests,
scripts, a version bump: quality, unit, ci), *console* (`ui/`: its tests, and a reviewer who
used the page), *normal* (the framework: all of `docs/feature-workflow.md`), *protected*
(dispatch, claims, leases, parking, dedup, rate limits, job message, database columns, secrets:
also `run faults` and a second reviewer). A mixed change takes the strictest.

A normal or protected change starts with the coverage map `docs/features/<feature>.toml`: one
`[[cover]]` per promise, saying what it `crosses` ("nothing" | "services" | "workers"), with one
new test at the cheapest level that shows it (unit | e2e | distributed), or
`refactor = "<reason>"` when nothing behaves differently. Every changed source file is in the
map. The `proof` gate runs each new test on the code before the change and refuses one that
passes there (a test of what must stay as it was goes under `guards`). Each entry also has an
`observability` table, which lists the logs, metrics and job stats the behaviour added (each
must be in the added code; see "Observability" below) or gives `none = "<reason>"`. The stages,
in order:
- sync: the branch contains the latest `origin/main` (merge it first, so the gates test what
  will merge);
- quality: ruff, black, pyright and mypy, plus a `/ponytail-review`;
- review: a reader who did not write it finds no bug a user would meet (`claude -p`; where that
  is not signed in, e.g. a cloud container, a subagent given `feature_gate.py review-prompt`,
  its report handed in with `run review --notes <file>`). Hand in failed reports too: later
  rounds read only the fix, and after three the user decides;
- unit: the mapped tests pass, and every changed line and branch under `reflowfy/` is covered;
- ci: what CI runs beyond that, as CI runs it: `tests/cli`, and the unit suite on CI's other
  Pythons (3.10);
- proof: every new test fails on the old code;
- e2e: the mapped `tests/e2e` tests pass on Docker, and every changed line under `reflowfy/`
  is reached in the services (coverage measured in the containers; `e2e_exempt` lists lines
  with a reason);
- e2e-dist: the mapped `tests/e2e_distributed` tests, if any, pass on a live stack;
- docs: the pages of the **reflowfy-docs** repo that a user would read about this change are
  updated on a pushed branch (`run docs --pages ...`), or `run docs --none "<why>"`;
- pr: after the push, the PR (and the docs PR) is open, at HEAD, mergeable, and every check
  on it is green (`run pr`; while CI runs, end the turn and run it again when CI reports).
  Watching the PR is part of the work: don't ask whether to.

Finish only when `python3 scripts/feature_gate.py verify` passes. Any edit makes every
passed gate stale, except to Markdown outside `reflowfy/` and `tests/` (CLAUDE.md, docs pages,
notes) and `graphify-out/`, which only `pr` is tied to. `run fast` runs sync, then
quality → unit → ci beside e2e (and review) at once: 227 s for what took 479 s one after
another (PR 160's diff, 4 cores; logs in `.feature-gates/logs/`); e2e-dist, ponytail and docs after. The e2e runner
installs its wheel into `.venv-e2e`, never `.venv`, so they do not clash. Where `verify` is
enforced:
- `Stop` (blocks once per state of the work: same changes, same gaps → it lets the agent
  stop, saying what is missing) and `git push` (Claude Code hooks in `.claude/settings.json`;
  the push waits for every gate but `pr`);
- the git `pre-push` hook (`feature_gate.py install-git-hook`, `verify --before-push`).
Never edit the gate files or add skip/xfail/ignore markers to get past them. If a gate can't
run here (no Docker, no distributed stack), say so plainly.

## Fix the root cause, never patch the symptom

Every bug, failing test, gate failure or review finding is fixed where it starts, not where it
shows. Before changing anything, say in one sentence *why* it happens; the change removes that
cause. Not acceptable as a fix:
- a retry, sleep, longer timeout or wider tolerance around something that fails for a reason
  (a flaky test is a race or a shared-state bug: find it);
- a special case, guard or `try/except` that hides a wrong value made earlier;
- loosening a test's assertion, or an `e2e_exempt` / skip for a line that is reachable, to get
  a gate green;
- a cache or copy that hides work done in the wrong place (move the work instead);
- duplicating logic instead of making the one owner reusable.
If the real fix is too large for the change at hand, say so plainly, name the cause, and leave
the symptom visible rather than masked.

## Observability (check this for every feature)

Whatever the feature, before calling it done ask where it becomes invisible in
production, and wire the ones that apply. `reflowfy/observability/` already has all
three; none of them need new infrastructure:

- **Log it** — `get_logger(__name__)`, `logger.info` for a decision a user would ask
  about ("why did nothing arrive?"), `debug` for volume. Inside the worker the job's
  `log_context` already binds execution_id/job_id/pipeline_name, so don't re-pass
  them. Never log record contents or credentials. (Re-passing one in `extra=` used to raise
  "Attempt to overwrite … in LogRecord" and fail the run; it now just replaces the bound
  value.) Don't name an `extra` key after an ECS object (`service`, `host`, `log`,
  `error`, …): the formatter moves it to `labels.<key>`, since Elasticsearch rejects
  the whole line otherwise.
- **Persist it on the job** — a new terminal outcome or a per-job number belongs in
  `JobStats` (`worker/job_stats.py`); it lands in the job row's `stats` JSON and is
  queryable after the fact. A log line alone is gone once it rotates.
- **Count it** — a new outcome gets a label value on the existing
  `reflowfy_jobs_processed_total` counter (as `skipped`/`deduplicated` do) rather than
  a new metric. Labels are low-cardinality only: never a message, an ID, or a record
  value.

**Trace ids on every line.** Inside a span (the worker's `process_job`, a FastAPI request) each log line carries ECS `trace.id` and `span.id`, added by the log record factory (`observability/context.py` `_trace_fields`) when the record is made, so a line the Elasticsearch handler formats on its own thread keeps its caller's ids. It replaced `opentelemetry-instrumentation-logging` (removed; its `otelTraceID` fields are gone). The e2e stacks export spans to the collector, which copies them to an OTLP receiver in the mock HTTP server (`POST /v1/traces`, read back with `GET /v1/traces/received?trace_id=`).

`docs/logging.md` lists every event and is written by `scripts/gen_log_events.py`: run it after adding or moving one (a unit test fails while the list is stale).

The bar: a new terminal state or silent short-circuit must not be indistinguishable
from an ordinary success in logs, job stats *and* metrics. `### Dropping a job` below
is the worked example. Skip all three only for pure refactors and internal helpers —
and say so.

## Architecture

Three deployable services, all sharing the same package and the same PostgreSQL database. Each service auto-discovers user code on startup; they coordinate only through Postgres and Kafka, never by direct calls.

```
HTTP POST /run → API (FastAPI) ──┐
                                 ▼
                    ReflowManager service (FastAPI, :8001)
                       │  PipelineRunner: runs source, shards into jobs
                       │  RateLimiter:    token bucket (Postgres-backed)
                       │  Dispatcher:     Kafka (distributed) or Local (in-process)
                       ▼
          PostgreSQL (executions, jobs, checkpoints)  ◄── workers report status here
                       │
                       ▼  Kafka topic reflow.jobs (distributed mode only)
              Worker pool (KafkaJobConsumer → executor) → Destinations
```

- **`reflowfy/reflow_manager/`** — the orchestrator. `manager.py` (`ReflowManager`) is a slim coordinator composing `execution.py` (execution records), `job_manager.py` (job + checkpoint tracking), `rate_limiter.py` (token bucket), `dispatcher.py`/`local_dispatcher.py` (Kafka vs in-process), and `PipelineRunner`, one class per concern stacked by inheritance: `pipeline_runner.py` (Phase 1: runs the source, builds and saves jobs; `build_job_payload`, `_PlanLease`) on `recovery.py` (`resume_execution`, `_recover_plan`) on `drive_loop.py` (Phase 2: the dispatch loop, its lease and every tunable — `MAX_IN_FLIGHT_JOBS`, `DRIVER_LEASE_SECONDS`, … — read as `drive_loop.X` so one patch reaches all three). `resolve_rate_limit` lives in `rate_limiter.py`. `app.py` is the FastAPI service exposing `/run`, plus routers for DLQ, stats, and schedules. `start.py` is the one way an execution starts (`check_runnable`, then `drive_execution` in the background, which marks a crashed run `failed`), on a daemon thread of the run's own (`on_thread_of_its_own`; `/resume`, `/retry-failed` and startup recovery too) — never a request's `BackgroundTask` or the loop's default executor, which uvicorn's graceful shutdown and the interpreter's exit wait for: a SIGTERM waited for every run in flight. Stopping, the manager hands its runs over (`start.stop_runs` from `_shutdown`, up to `RUN_STOP_TIMEOUT_SECONDS`, 20, in a thread; logs `runs_handed_over` / `runs_still_going`; the charts give the manager `terminationGracePeriodSeconds: 120` and the scaffolded compose `stop_grace_period: 2m` for it and the hooks' wait; a loop standing by for another manager's lease or backing off a database/Kafka outage waits on the stop itself, `drive_loop._wait_unless_stopping`, and a handed-over run's `_drive_execution` returns None, no counts): `drive_loop.STOPPING` stops every loop as a pause does (`dispatch_handed_over`), the job in hand finishes and the execution stays `running` with its lease released, for the next manager. `supervisor.py` (distributed mode, every 30 s) takes over a planned run whose dispatch lease went stale (`executions.distributed_plan`), on a thread of `on_thread_of_its_own` like any run, and is stopped before the hand-over (logs `dispatch_recovered`, `reflowfy_dispatch_recoveries_total{result}`; `docs/postgres-resilience.md`) (left to the interpreter's exit, a loop kept going and its next local job failed with "cannot schedule new futures after shutdown"): `/run`, `lifecycle.run_pipeline`, the cron scheduler and the DLQ all use it. The two schedulers use `stage_execution` (check, then add the execution row to the poll's own transaction, uncommitted) and, after the poll commits, `start_in_background`: the execution and the DLQ job marked `completed` / the schedule's advanced `next_run_at` are one commit, so a crash or failed commit can no longer start a run while the row still looks due (a second run next poll). A row saved but never started is a `pending` execution with no plan, which startup recovery fails. The schema is the SQLAlchemy models plus the column migrations in `database.py`; an index for a table that already holds data goes in `database.INDEXES` (one of `Job` declared in `models.py` too: `test_db_hardening.py` compares them), built after the migrations on a thread of its own (`start_index_builder`; the manager serves meanwhile) by `_create_missing_indexes`: `CREATE INDEX CONCURRENTLY` on autocommit connections (a plain `CREATE INDEX` blocks every write to the table while it builds), with no lock timeout (it waits for every older transaction, and blocks only DDL meanwhile), one process at a time under a session advisory lock (`INDEX_BUILD_LOCK`, waited for with `pg_try_advisory_lock` every 5 s, idle between tries: a session blocked in `pg_advisory_lock` holds a snapshot that the holder's concurrent build waits for, a deadlock Postgres cannot see), only when missing or INVALID (a build that died, dropped first); a failed build logs `index_build_skipped` and waits for a later start (`index_built` with `rebuilt`, `duration_seconds`).
- **`reflowfy/store/`** — persistence shared by the manager, the worker and content dedup: `models.py`, `db_settings.py` (`database_url()`, keepalive settings), `states.py` (`JobState`/`ExecutionState`/`DLQStatus`/`ScheduleEnabled` string constants with their groups — write a state through them, never as a literal; `ExecutionState.FROM` — the states each execution state may be entered from — and `jobs_dispatched(counts)`) and `leases.py` (`JobLeases`: the worker heartbeat and the manager's job leases, read together; both services log `job_lease_too_short` at startup when the running lease is under 3 heartbeats).
- **One clock, retention.** Times compared with the database's are written by it: `utc_now()`, and `utc_in(seconds)` for leases and `next_attempt_at` (a worker running ahead delayed every retry). A requeued job gets `next_attempt_at = now`, never NULL, or the mark of its old send takes it for sent. Every `completed_at` (jobs: the worker's outcome, cancel, the lease sweep, `update_job_state`; executions: any terminal transition, and `started_at`) and `pipeline_starts.updated_at` (default/onupdate, index `idx_pipeline_starts_updated_at`) and `error_history[].at` (from the job's claim, `JobStats.earlier`; none for a job that was not claimed) are written as `store/db_clock.utc_now()` — the database's `timezone('UTC', statement_timestamp())` — never a process's clock, so a worker running behind cannot stamp its jobs out of order. Write any new history timestamp the same way, and compare against `database_now(db)`, not `datetime.now()` (the console's per-minute and hourly buckets in `job_history.py` and the `/stats` `since` bound, the retention sweep, and `/system/health` judging the workers' `worker_processes` beats, which `worker/presence.py` stamps with `utc_now()`, do). The retention sweep (`content_dedup_scheduler.purge_expired_executions`; at most 100 executions and 10 000 jobs per commit, their execution rows locked `SKIP LOCKED`) keeps a run with a failed job `FAILED_EXECUTION_RETENTION_HOURS` (168, never less than `EXECUTION_RETENTION_HOURS`; 0 = forever) so `/retry-failed` still has its jobs, and deletes a purged run's `pipeline_starts` rows; a run whose child request is still `pending` waits until the poller settles it (purged with its parent, the row would never be named again; logged `executions_kept_for_child_runs`). Log `executions_purged` (`failed_executions_purged`, `pipeline_starts_purged`).
- **`reflowfy/worker/`** — `consumer.py` (`KafkaJobConsumer`) pulls jobs off Kafka; `executor.py` (`WorkerExecutor`) runs a job end to end on top of `job_store.py` (`JobStore`: the claim, heartbeat, outcome and retry writes, all fenced by the claim token; the content-dedup claims are `record_claims.py`, `RecordClaims`) and records `job_stats.py` (`JobStats`). `presence.py` (`WorkerPresence`, a task on the consumer's loop) writes the process's own `worker_processes` row (`store/models.py` `WorkerProcess`): registered after connecting (rows not beaten for 24 h deleted), then every `WORKER_HEARTBEAT_SECONDS` (10) its partitions, job in hand and its deliveries by outcome (`job_outcomes`, the `reflowfy_jobs_processed_total` labels, told by `WorkerExecutor.on_outcome`), `stopped_at` once drained; a failed write logs `worker_heartbeat_failed` once per outage and never stops the worker. The manager's `GET /system/health` (`reflow_manager/system_health.py`, forwarded by the API) reads them: manager, postgres (connections of `max_connections`), kafka in distributed mode (the workers' group lag per partition, `core/kafka_lag.py` — the one lag implementation, which the Kafka destination's lag check sums), workers (online / stale after three missed beats of the worker's own interval / stopped; degraded while a partition is held by no online worker), each `ok`/`degraded`/`down`, the worst on top; a probe that raises logs `system_health_probe_failed`. The console's System page reads it. Unit tests stub the presence writes (`tests/unit/conftest.py`; `@pytest.mark.real_presence` opts out).
- **`reflowfy/api/`** — thin FastAPI front door that forwards run requests to the ReflowManager. It is the web UI's only backend (the manager stays internal): `manager_proxy.py` forwards an explicit allow-list (`FORWARDED`) of manager routes (execution stats/jobs/actions, `/stats/*`, the DLQ and archive) with the token, method, query and body; 400/404/409/422 pass through, anything else is a 502 logged `manager_proxy_failed` with the route template only. A manager route the UI needs must be added to `FORWARDED` (`test_every_forwarded_route_exists_on_the_manager_with_its_answer_model` checks each exists and that `FORWARDED` names its `response_model`). `ui.py` serves the web console (`ui/`) at `/ui` with a strict CSP, open without the token (`api_auth.UI_PREFIX`): the copy built into the wheel (`reflowfy/ui_dist`, package data, filled by `scripts/build_ui.sh` — run it before `python -m build`, or the wheel has no `/ui`; `run_e2e_tests.sh` and `e2e_dev.sh up` do, so the e2e stack needs npm), else the folder `REFLOWFY_UI_DIR` names, and `none` turns it off (logs `ui_served` with `ui_source`, `ui_not_served` with `reason`); `reflowfy/ui_dist` is build output, not committed; `GET /config` (version, `auth`, `KIBANA_URL`) is what the UI's sign-in reads to check a token. The manager's `GET /executions` (a list, newest first and ties by id descending — the order of `idx_executions_created_at`; `state` comma-separated, `pipeline`, `since`/`until`, `limit`/`offset`, and `before=<execution_id>` for the page after that run, 422 if it names none) is forwarded by the API's `execution_routes.py`, not the proxy. An execution row carries `triggered_by` (`store.states.ExecutionTrigger`: `api` for `/run`, `schedule`, `dlq`, `pipeline_start`, `run_pipeline` from a hook; set at creation — `start.stage_execution` requires it — logged `execution_created`, filter `GET /executions?triggered_by=`; NULL on older rows), `mode` (`local`/`distributed`, set by the planner, log `execution_mode`), `started_at` (the first move to `running`, in `update_execution_state`'s CAS as `coalesce(started_at, now)`, so a resume or `/retry-failed` keeps it; NULL while pending) and `records_in/out/skipped/deduplicated`, which `JobStore._add_record_counts` adds in the commit that finishes each completed or deduplicated job (not a failed one: a retry would count it twice). They are NULL on rows from before the columns. The console's history reads come from `reflow_manager/job_history.py` (one grouped query each, over `jobs.completed_at`, indexes `idx_jobs_completed_at` and, for one execution, `idx_jobs_execution_completed_at`): `/executions/{id}/stats` carries `max_in_flight` (`drive_loop.MAX_IN_FLIGHT_JOBS`) and `jobs_per_minute` (jobs finished in each of the last 30 minutes, oldest first), `/executions/{id}/jobs?compact=true` cuts every payload list past 20 items (`payload_preview`, the cut lists and their lengths in `job_payload._truncated`), `/executions/{id}/errors?group=error_type` and `GET /stats/errors?since=&pipeline=&error_type=` group failed jobs by `stats.error_type` (`error_groups`, sample message masked; `until=` ends the range and `parts=N` adds each group's `over_time`, `failures_over_time`), `GET /stats/timeline?since=&until=&step=` (`timeline`) counts the jobs finished in a range in all, per step, per pipeline and for the range as long before it, `/executions` and `/analytics/executions` take `active_since=` (still open or ended from then on: the runs of a range, however early they began), and `/stats/overview?since=` adds `hourly` (jobs by outcome and records in/out per hour); `since` is at most 31 days back (422). Each job's `stats` keeps `steps` (`job_stats.step_entry`: name, mode, records in/out, `duration_ms`, `concurrency`/`skip_reasons` when set) beside `transformation_times`. The UI (`ui/src/api/live.ts`) reads them. **Typed answers:** every JSON object the console reads is a pydantic model in `reflowfy/contracts/` (`Answer`: `extra="allow"`, so a key the model does not name passes; `one_of(store.states values)` fields are checked, so a value the code does not write from a constant is a 500, not handed out — a value read from stored JSON or the environment stays a plain `str`). Manager routes declare it as `response_model` with `response_model_exclude_unset=True` (the answer holds exactly the keys the route wrote); the API declares the same models on the routes it serves and forwards (`FORWARDED` triples; the forwarders pass the manager's bytes on, so there it is documentation). `scripts/gen_console_types.py` writes `ui/src/api/schema.ts` from the API's OpenAPI document (openapi-typescript cannot run on TypeScript 7); `client.ts` `call('GET /executions/{execution_id}/stats', {execution_id})` is typed by its `Answers`, and `tests/unit/test_console_types.py` fails while the committed file is stale — **change a contract, then rerun the generator**. A source whose `describe()` returns another shape than `{type, config}` is not describable (logged), not a 500 for the whole list. `AbstractPipeline.to_dict()` redacts `config` and schedule params and carries `description` (the class attribute Swagger shows), and, without a run, `steps` (name + `sync`/`async`/`per_record`, `describe_steps`), `source` (`BaseSource.describe()` of what `define_source` builds from the defaults: type + settings, credentials masked, lists by length; a PushPipeline's `pushed records` unless it fetches by key), `destination` (the classes `define_destination` returns, as returned: a `fan_out(...)` is `FanOut`, a bare PushPipeline class its own name) — both None when they need a run, like the transformation list; those hooks are called with the defaults once per pipeline per process (`_code_description`, kept on the instance under the pipeline's own lock; it was every `GET /pipelines`, each console poll; a hook that fails there stays None until a restart, logged once as `pipeline_not_describable` with the error type; requests arriving together run the hooks once); every describe hands the hooks `describe_params()` (the defaults; a PushPipeline adds an empty `pushed_records`) and every route that describes a pipeline (`/pipelines`, `/pipelines/{name}`, the manager's `/stats/pipelines/{name}`) is a plain `def`, run in FastAPI's threadpool (the built-in connectors connect only on use; a hook that connects or reads a `secret()` at build time does it there, once); a list deeper in a source's settings than the top level is shown by its length past 20 items (`DESCRIBE_LIST_SHOWN`) — and `has_end_hook`, `end_hooks` (which ones), `computes_rate_limit` / `computes_record_rate_limit` (it overrides `define_rate_limit` / `define_record_rate_limit`, so the attribute is not what a run gets). `GET /pipelines` gives `run_path` null for a pipeline whose parameter clashes with the run route's own. Map: `docs/features/console-bug-fixes.toml`. Each job's `stats` adds `destination_type` (a fan-out's chosen classes, comma-separated; unset on a job deduplicated whole before its send) and `error_history[].at`. `GET /schedules` adds `last_execution_state` (one outer join) and `?upcoming=N` (≤ 20) `upcoming_runs`, none while paused or no longer declared (`enabled` false). Map: `docs/features/ui-gateway.toml`.
- **`reflowfy/core/`** — the user-facing pipeline model and the bottom of the import stack. `abstract_pipeline.py` defines `AbstractPipeline` (with `define_source` / `define_transformations` / `define_destination` / `define_parameters` hooks). `push_pipeline.py` (`PushPipeline`) is the pipeline whose records are pushed to it (see "PushPipeline" below). `execution_context.py` carries runtime params/metadata through a run. Also the shared pieces everything above uses: the error hierarchy (`exceptions.py`, including `SourceError`/`DestinationError`/`TransformationError`, re-exported from their old modules), `record_steps.py` (record concurrency, skip-reason counting), `kafka_settings.py` (the one builder of aiokafka connection arguments + `KafkaSettings.from_env()`), `planning.py` (`chunk`).
- **Import direction** (`tests/unit/test_layering.py`): `core` imports no connector or service; `sources`/`destinations`/`transformations` import no service and not each other; `store` imports no connector or service; `contracts` (the answer models, the request bodies and the API's waits, `contracts/requests.py`) imports only `store.states` and `core.run_reason` below the services; `execution` and `worker` never import `reflow_manager`. There are no exceptions; a new upward import fails that test.
- **`reflowfy/cli/`** — `typer` app (`main.py`); each subcommand registers itself from `commands/` (`init`, `new`, `run`, `build`, `check`, `deploy`, `test`). `reflowfy test` is `commands/test.py` (running batches, fixtures) + `preview_report.py` (options, `BatchReport`, rendering) + `preview_inputs.py` (finding the pipeline, collecting params). `--json` writes only the report to stdout (anything a pipeline prints, and the CLI's own progress and errors, go to stderr: the console follows `sys.stdout`, which is stderr until the report; it is not muted, or an error before the report would be lost); each batch carries `jobs`. typer 0.29+ vendors its own click (`typer._click`; the lock pins 0.24, but `pip install reflowfy` gets the latest): never call context-dependent `click` functions (`click.get_current_context()` crashed `--json`); take `ctx: typer.Context`. `cli/select.py` raises `typer.Abort` (the separate click package's `Abort` is not caught by such a typer). Commands that shell out call `cli/utils.require_tool` first, so a missing docker/kubectl/helm is a one-line error, not a traceback. `build` and `run --build` then ask Docker for the base image with a limit of `DOCKER_ANSWER_SECONDS` (20): a Docker that takes the question and never answers used to hang them silently (map: `docs/features/silent-docker.toml`). A parameter with `choices` (a `Literal`), and the pipeline when a file holds several, is picked with the arrow keys (`cli/select.py`: pure `split_keys`/`step`/`render`, `select` reads keys with `click.getchar` and redraws with Rich `Live`) when stdin and stdout are a terminal and `REFLOWFY_NO_MENU` is unset; otherwise the typed prompt, which also takes a row number. `-p` and `--no-input` never open it. Tests: `tests/unit/test_cli_select.py`, `test_cli_test_command.py::TestChoicePicker`, and `tests/cli/test_choice_picker.py` (a real pseudo-terminal).
  `reflowfy test` adds a batch's jobs up, one line per step (`preview_report.total_steps` over
  `BatchReport.job_steps`; `-v` prints each job, `--json` keeps every job's steps), and its text log
  lines leave out the execution id and the tested pipeline's name (`TextFormatter.leave_out`; JSON
  and Elasticsearch lines keep them). `reflowfy run --build` uses Docker's cache; `run -d` prints
  the addresses `docker compose port` reports. The scaffolded `pyproject.toml` has `reflowfy[test]`
  in its `dev` group (the images sync `--no-dev`). Map: `docs/features/everyday-loop.toml`.
  A project's root holds `src/pipelines/` (or `pipelines/` itself, for a project without `src/`; the
  folder is `PIPELINE_MODULE`'s), or at least a `src/`: `cli/project.components_dir()`. Elsewhere `new` writes nothing and exits
  1, and `new`, `test` and `validate` print `not_in_project()`: `Run: cd <the project>`, looking one
  folder down, then up. `reflowfy test` with no name lists the pipelines (exit 2, or 1 when a file
  of the project is broken);
  `did_you_mean` is the one "closest name" hint. A new command needs a place in `main._BY_USE` (the
  order of `--help`) and a first docstring line that fits one row. Map:
  `docs/features/finding-your-way.toml`.
  **Who decides a chart setting** (`cli/helm_values.py` `HelmValues`), weakest first: chart defaults,
  deploy's own and `.env`, `deploy/values.yaml` (read when present; `reflowfy init` writes it, all
  commented out), `--values/-f` files, an option typed on the command line, `--set`. Helm ranks every
  `--set` above every `-f`, so `put` leaves a weaker setting out of `--set` when a file has it, and
  prints which one is not used. A check in `deploy.py` (Kafka, SASL, KEDA, token) must ask `values.get`/`is_on`, by chart key (options are mapped in `deploy_values.OPTIONS`), never the option alone, or it ignores the file. The chart prefers an
  `existingSecret` over the plain value, so such a pair goes through `put_credential`, which leaves the
  weaker one out. `.env` settings without
  an option are in `CHART_VALUES` (`cli/deploy_values.py`), run history in `HISTORY_VALUES` beside it; both are
  sent with `put` like the rest (`put_history`), never with a bare `--set`.
  Credentials (`is_secret_key`) go in a 0600 file passed last, never in `--set`. `--dry-run` runs
  `helm template` and prints each setting with its source; Secret data and variables named like a
  credential are hidden. No message quotes a value or a line of the file: it can hold a password. Another disk size or
  storage class for an existing database is refused before Helm runs. Map:
  `docs/features/helm-control.toml`.
  **Chart settings.** `api`, `reflowManager` and `worker` each take `extraEnv`, `extraEnvFrom`, node placement,
  labels, annotations, a service account and volumes; top-level `extraEnv`/`extraEnvFrom` reach all three. A
  service's own variables are a named template (`reflowfy.<service>.env`) that `reflowfy.env` merges
  with the user's: a name of the chart's own is replaced in place (a name twice in one container
  loses one of them on an upgrade, and `$(DATABASE_PASSWORD)` needs the variable before it). So a new variable goes
  in that template, never after it. A new setting goes in `values.yaml` **and** `values.schema.json`,
  which refuses unknown names (`postgresql` and `global` are open: Bitnami's);
  `test_the_schema_knows_every_setting_of_the_chart` compares them with the templates. Large numbers
  go through `int64`, else 1000000 from a values file is written `1e+06`. What the three pods share is in `_helpers.tpl` (`reflowfy.podMetadata`, `podCommon`, `waitFor`). Try KEDA without a cluster:
  `k3s server --disable-agent`, KEDA's CRDs and its operator image on the host network do
  0 to 1 and back. Map: `docs/features/helm-control.toml`.
  `reflowfy deploy --platform openshift|kubernetes` (`DEPLOY_PLATFORM`, default `openshift`): both run the same `helm upgrade --install`; `openshift` then runs `oc expose` for the two Routes, `kubernetes` (Rancher, any cluster) never calls `oc expose`, passes `--api-host`/`--manager-host`/`--ingress-class`/`--ingress-tls-secret` to the chart's `ingress.*` (`templates/ingress.yaml`, rendered only for the hosts given) and turns on `postgresql.primary.podSecurityContext` (fsGroup): without it the Bitnami image cannot create its data directory on a root-owned volume (seen on k3s; OpenShift's SCC supplies the group). Only the pod context: the container one makes the root filesystem read-only, untested with the official `postgres` image `.env` names. Helm stays the installer rather than `helm template | kubectl apply`: the chart's `lookup` keeps the rate-scheduler token across upgrades. Behind the Ingress, the chart sets `FORWARDED_ALLOW_IPS=*` on the API and the manager (uvicorn otherwise ignores `X-Forwarded-Proto` and redirects https clients to http, which costs them the token: 401) and a 5 s `preStop` sleep (without it a redeploy answered 502 for 1-2 s); `NOTES.txt` warns when the TLS secret does not exist. Tried on k3s with nginx and Traefik. Maps: `docs/features/deploy-kubernetes.toml`, `deploy-kubernetes-tls.toml`. The bundled PostgreSQL's disk size cannot change on an existing StatefulSet (the chart's default went 1Gi → 10Gi in 1.1.17 and broke every upgrade half way), so `existing_database_disk` reads it (and its storage class) from the cluster (`cli/utils.ask_cluster`: kubectl, else oc) and passes it on. **Never change a default under `volumeClaimTemplates` or another immutable field without that.** Map: `helm-control.toml`. An API server without pods is enough to try upgrades: `k3s server --disable-agent`.
- **`reflowfy/sources/`, `destinations/`, `transformations/`** — built-in connectors plus the `@transformation` and `@destination(per_record=True)` decorators (see "Decorators" below). `factories/` builds connector instances from serialized config.
- **`reflowfy/execution/`** — the per-job core shared by the worker and `reflowfy test` (`job_runner.py`, `transformation_runner.py`), and content dedup. (The API's one client for the manager's `/run` is `api/run_client.py` `RunClient`: every route shares it and each call names its `mode`; `local` makes the manager use `LocalDispatcher`; its result is an `AcceptedRun`. Any new call to the manager goes through `api/manager_client.py`.)
- **`reflowfy/helm/`** — packaged Helm charts (api / reflow-manager / worker) used by `reflowfy deploy` for OpenShift/Kubernetes (KEDA-autoscaled workers).

### Worker job message (v2 schema)

The manager dispatches a JSON message per planned slice on Kafka topic `reflow.jobs` (or in-process via `LocalDispatcher`). It carries `schema_version` (currently `2`), `execution_id`, `job_id`, `pipeline_name`, a self-contained `source: {type, config}` descriptor (the narrowed slice from `BaseSource.split()`, reconstructible via `SourceFactory.create`), and `metadata` (execution context: runtime params, batch/retry info) — **no records, transformations, or destination travel on the wire**. The worker rebuilds the source from the descriptor, calls `source.fetch()` to pull just that slice, then resolves transformations and the destination dynamically by looking up `pipeline_name` in the (auto-discovered) `pipeline_registry` and calling `pipeline.define_transformations`/`define_destination` against the real fetched records. `KafkaJobConsumer` rejects messages of any other `schema_version`, except 3.

**A job too large for Kafka travels by reference** (`store/job_reference.py`). When the producer (`max_request_size`, 1 MiB) or the broker (the topic's `max.message.bytes`) refuses a message for its size, `KafkaDispatcher._send` sends it again as `schema_version` 3: everything but `source`, `job_params` and `metadata.runtime_params`, so what is added at send time (`total_batches`, `record_budget`) still travels. The consumer reads the rest from `jobs.job_payload` (`JobStore.load_payload`, which waits out a database outage like the claim) and goes on as with any message. Only a refused reference fails the job (`job_unsendable`). **Upgrade the workers before the manager**: a worker from before logs `message_bad_schema` and skips a version 3 message without claiming its job, which is sent again after `JOB_DISPATCH_LEASE_SECONDS` (3600). Logs `job_payload_by_reference` (info for a run's first such job, then debug; `message_bytes`), `payload_load_ms` on `job_received`, `job_payload_missing` (no row: skipped, counted as `invalid`). Map: `docs/features/breaking-points.toml`; tests `tests/unit/test_large_job_messages.py`.

Full design: `docs/superpowers/specs/2026-06-24-worker-side-sourcing-design.md`.

### Auto-registration (important)

Pipelines register themselves with **no explicit registry calls**. `AbstractPipeline` uses a metaclass (`PipelineMeta`) that instantiates and registers any subclass defining a `name` attribute at class-definition time. If `__init__` raises (e.g. missing config), registration is skipped — the pipeline won't appear; the error is logged (`pipeline_register_failed`) and kept (`pipeline_registry.failures()`). The `pipeline_registry` (`core/registry.py`) is a thread-safe singleton; the same class registered again is a no-op, but a *different* class (by `module.QualName`) claiming a taken name is refused, the first kept, logged as `pipeline_name_conflict` and kept in `conflicts()` (it used to be skipped silently and the other file's pipeline ran under the name). Discovery keeps files that failed to import (`pipeline_discovery.load_failures()`); `project_problems()` joins them, with the mistakes below. `reflowfy test` exits 1 on an import failure or a conflict (a construct failure is a warning), `reflowfy validate` lists them all, and the API's `GET /pipelines` returns them as `problems`.

**An author's mistakes are refused, never accepted** (`core/authoring_checks.py`; map: `docs/features/authoring-mistakes.toml`). Types come first: the scaffolded `pyproject.toml` has `[tool.pyright]` and the pipeline templates put `@override` on every hook, so a forgotten `return` and a misspelled hook are errors in the editor. The rest is checked at run time: `refuse_none(hook, value)` raises `HookResultError` (a `TypeError`, so never retried; `error_type` `HookResultError`) for a hook that returned None, carrying the hook's own line for the CLI's "Where", and `as_transformation` raises it for a plain function as a step. A None `define_destination` is accepted only with no records. `misspelled_names` finds a class or `__init__` attribute at least 0.9 alike (difflib) to a public name reflowfy defines, unless that name is set too, the project's source reads it (`self.rate_limits["eu"]`), or it starts with `_`; `unnamed_pipelines` finds leaf classes with every hook and no `name` (a base for others can be named `_Base`). Both are in `project_problems()` (`validate`, `GET /pipelines`) and logged by discovery as `pipeline_code_problem`; `reflowfy test` exits 1 on the tested pipeline's misspelling. A new pipeline setting or hook needs nothing added there: the names are read from the framework's classes. `cli/utils.quiet_loading` keeps the loaders' logged tracebacks out of `validate` and of `test` without `-v` (`LOG_LEVEL=DEBUG` keeps them). The files in `tests/e2e/test_pipelines` must stay free of problems; mistakes for tests are in `tests/cli/authoring_mistakes.py`.

Declarations are checked when the pipeline is built, so a mistake is a registration failure, not a failed run: a hook the framework cannot call (`HOOK_ARGUMENTS`; a new hook needs an entry), a `dedup_key` without `staticmethod`, a rate that is no number or negative (`rate_value`, which planning uses too), a framework key (`FRAMEWORK_KEYS`) declared with another type. `refuse_unusable` / `refuse_unplannable` raise `HookResultError` for a hook result the framework cannot use, not only None.

**The registered instance is shared, so planning is a value.** The registry holds one instance per pipeline. `resolve(params)` validates, applies defaults, calls `define_jobs` and returns a `ResolvedPlan(params, jobs, execution_only)` (`core/planning.py`), storing nothing on the pipeline. It used to store the plan on the instance (`_source`, `_resolved_params`), and executions of the same pipeline running at once (a burst of `/run` calls, two schedules firing together) overwrote each other's plan: 16 simultaneous runs all got the wrong job count, most of them none. `tests/unit/test_concurrent_executions.py` forces that interleaving. Each job of a plan is a `PlannedJob(source, params)`: `plan_slices` yields them, `reflowfy.job(records, **params)` builds one, `PushPipeline.plan_batch` builds one per batch of pushed records (the manager and `reflowfy test` both use it), and `ResolvedPlan.job_params(job)` is the one merge (execution params minus `execution_only_params` — `records` for a PushPipeline — plus the job's own). Anything new that stores per-execution state on a pipeline instance reintroduces the bug.

`PipelineMeta` also records the pipeline's params TypedDict (see below) from the subscripted base, reading `namespace["__orig_bases__"]` before it instantiates the class.

`core/pipeline_discovery.py` (`discover_and_load_pipelines`) imports every module under the `PIPELINE_MODULE` directory (default `pipelines`) plus sibling `sources/`, `destinations/`, `transformations/` dirs, which triggers the metaclass and decorator registration. All three services call this on startup. In E2E, `PIPELINE_MODULE` is overridden to `tests.e2e.test_pipelines`.

**Subfolders show in Swagger.** A pipeline in `pipelines/bob1_pipeline/pipeline1.py` gets its run route at `/pipelines/bob1_pipeline/<name>/run`, grouped under a `bob1_pipeline` Swagger tag (the folder alone, no `pipelines/` prefix) (`api/routes.py` `pipeline_folder`, from the class's `__module__` relative to `PIPELINE_MODULE`). There is no flat alias: a pipeline answers only on its folder path. Pipeline names stay globally unique; the folder is only for display and URLs. `GET /pipelines` reports `folder` and `run_path`. There is no per-pipeline `GET …/status` route (removed); use `GET /pipelines` or `/executions/{id}/status`.

### Typed runtime_params

`runtime_params` is one flat dict merging the user's parameters with the framework's reserved execution-context keys (built by `build_flat_runtime_params_from_metadata` in `core/execution_context.py`). `core/runtime_params.py` names that shape: `RuntimeParams` (a `total=False` TypedDict of the reserved keys), the `P` TypeVar bound to it, and the `Param` marker for defaults.

A pipeline declares its parameters **once**, as a type: `class MyPipeline(AbstractPipeline[MyParams])` where `MyParams(RuntimeParams, total=False)` adds its own keys. Every hook then receives `MyParams` instead of `Dict[str, Any]`, and `define_parameters()` is *derived* from it by `params_from_typeddict` (`core/abstract_pipeline.py`) — so validation, defaults, CLI prompts and the generated OpenAPI routes all follow from the same declaration. A hand-written `define_parameters()` override still wins.

**Declaring one is the recommended style, not a requirement.** A pipeline with no parameters of its own uses `AbstractPipeline[RuntimeParams]`, so nobody needs an empty TypedDict. Every pipeline under `pipelines/` and `tests/e2e/test_pipelines/` declares one; an unsubscripted `AbstractPipeline` (many in `tests/unit/`) still registers and runs, with no warning, and its hooks get `Any`.

Notes:
- `P` defaults to `Any` (PEP 696, via `typing_extensions`), **not** to `RuntimeParams`. That is what keeps the ~130 unsubscripted `AbstractPipeline` subclasses working: defaulting to `RuntimeParams` makes every pre-existing hook annotated `Dict[str, Any]` a Liskov violation.
- TypedDicts are closed, so a pipeline that declares `MyParams` must also declare the enrichment keys its own code *writes* into `runtime_params` (see `tests/e2e/test_pipelines/runtime_params_enrichment_pipeline.py`). Untyped pipelines are unaffected.
- `reflowfy test` / `reflowfy.testing` give hooks every reserved key a worker job has (`preview_runtime_params`: batch 1 of 1, a first attempt), so a hook reading one behaves the same in both. `total_batches` counts only checkpoint batches that hold jobs.
- Reserved keys are all optional because the execution context is built per job: `define_source`/`define_jobs` run before `execution_id` et al. exist. Read them with `.get()`.
- `FRAMEWORK_KEYS` cannot be `define_parameters()` names or `job(...)` params (the framework writes them over any value). A key with a default is never required, and defaults are copied per run.
- `PushPipeline` injects **`records`** (the caller's whole pushed list) and declares that parameter for you — do not put it in `define_parameters()`. It lives on `RuntimeParams` beside `pushed_records`, and `define_jobs` is the only hook that reads it. No job receives `records` (`PushPipeline.execution_only_params`, applied by `ResolvedPlan.job_params`); see "PushPipeline" below.
- `BaseTransformation.apply` deliberately keeps `Dict[str, Any]` — a transformation is shared across pipelines, so it cannot name one pipeline's params type.
- Worked examples: `typed_params_pipeline.py` (+ `tests/e2e/test_typed_params.py`), `push_api_advanced_pipeline_test.py`, `define_jobs_test_pipeline.py`. Derivation is unit-tested in `tests/unit/test_typed_runtime_params.py`.

### PushPipeline

`core/push_pipeline.py`. An `AbstractPipeline` *pulls* its records from its source; a
`PushPipeline` has them *pushed* in: `{"records": [...]}` in the `/run` body (any JSON objects).
`define_jobs` splits them into jobs of `records_per_job` (default **100**) via `plan_batch`:

- **No `define_source` (default):** each job's records are its share of the pushed records,
  verbatim (a list → `StaticSource`), and the job carries **no params of its own** — the records
  travel once, as the job's data. `fetches_by_key()` is False. The worker's per-job core
  (`job_runner._set_pushed_records`) still sets `runtime_params["pushed_records"]` to a deep copy
  of the fetched records, so transformations and `define_destination` read the job's share in
  both modes (the copy stays as pushed while steps change the records). Not when `define_jobs` is overridden: those jobs' records are what it built; it attaches `pushed_records` itself if it wants.
- **`define_source(self, records, runtime_params)` implemented:** the pushed records say what to
  fetch. It is called once per job with that job's share (`records_per_job = 1`: once per record)
  and a copy of the params holding it as `pushed_records` too; the job carries that copy minus
  `records`. Keys it adds stay with that job. `id_based_api_source` without `ids` reads
  `pushed_records`. Only a PushPipeline's takes the records: every call goes through
  `_build_source`, which still calls the form up to 1.2.0, `define_source(self, runtime_params)`,
  when the hook can be called with one argument and that is not named `records`
  (`authoring_checks.takes_pushed_records`; `check_signatures` accepts both forms). Type
  checkers accept only the new form: `_Typing.hidden_from_mypy` (`abstract_pipeline.py`) and
  `_Base` (`push_pipeline.py`) let it differ from AbstractPipeline's without an ignore comment;
  the cost is that mypy, not pyright, no longer checks AbstractPipeline's `define_source`.
- **Pushed records are passed as they were pushed**; nothing guesses their shape.
  `pipeline_destination` pushes whole ones, `{"data": {...}}`, so an id is `r["data"]["id"]`. A
  source refuses a whole record where it takes a value (`WHOLE_RECORD_HINT`): API ids, and
  Elasticsearch `terms`, which reads every key and value inside one as a term. `check_target`
  validates the target of a start on the real records (while they are unknown,
  `validate_params_alone`: without the target's own `validate_parameters`), and
  `RecordDestination._send_groups` asks every required group's `BaseDestination.check_records`
  before it sends to any: on exactly the records about to go, not when the destination is
  resolved (a rate-limited job resolves it for a trial slice, and dedup drops records later).
  `plan_slices` splits a source with its job's own params. Map:
  `docs/features/push-define-source.toml`.
- `define_jobs` overridden: owns the planning, reads `params["records"]`; `define_source` is then
  optional.
- `records` is validated as a non-empty list; declaring it in `define_parameters()` raises.
  `to_dict()` reports `type: "push"`, `records_per_job`. The worker logs `pushed_records_count`
  (never the records) in the job's `log_context`.
- `reflowfy test` previews one report per job (`Job n/N: k record(s)`); `reflowfy.testing.run_pipeline(records=…)`
  on a PushPipeline is the pushed input (not wrapped, planned by the pipeline).
  `reflowfy new pipeline --push` scaffolds one.
- Replaced `IdBasedPipeline` on 2026-12-08 with no alias: `input_ids` → `records`,
  `current_ids` → `pushed_records`, `current_id` removed, `ids_batch_size` (default 1) →
  `records_per_job` (default 100). Spec: `docs/superpowers/specs/2026-12-08-push-pipeline-and-start-pipeline.md`.
  Tests: `tests/unit/test_push_pipeline_resolve_source.py`, `test_job_planning_scale.py`,
  `test_core_gaps.py::TestPushPipeline`; E2E `tests/e2e/test_push_pipeline.py`.

### Archaeologist (a push run's records from Elasticsearch)

The console's run panel of a PushPipeline finds its records with a search (`reflow_manager/archaeologist.py`, `ElasticSource.find_ids`, routes `GET /archaeologist/sources`, `POST /archaeologist/search`, `POST /archaeologist/run`, all in `FORWARDED`). There is no registry of sources, so `searchable_sources` (each once per process; a function again while it fails) offers the functions of `sources/` modules annotated `-> BaseSource` that need no argument (no other is called: it could do anything; `NotAnnotated` in the log) and the `ElasticSource` objects there, as a connection only (`connection_only`). A pipeline is never offered, whatever its `define_source` builds (decided 2026-12-24).

- **What was approved is what runs, and it never travels.** A search reads every value of the field on a point in time kept `KEPT_MINUTES` (30), and answers its `pit_id`, the count, a digest of the IDs and ten samples. The run names that search and the digest; the manager reads the values again there and refuses (409) other IDs (`now` is fixed in `range` clauses only) or a search that is gone. Closing a search waits `CLOSE_SECONDS` (2) at most, so a started run is never told as a failure.
- The records are the plain values, `[2838, 2839]` (not `{id_field: value}`, as in 1.2.1): each once (`1`, `True` and `"1"` are three), documents without it counted and left out. At most `MAX_DOCUMENTS` (200 000) and `SEARCH_SECONDS` (20, under the proxy's 30).
- What is typed is data: `find_ids` renders no template. An error of Elasticsearch gives its type and reason, never a login.
- The run is an ordinary `/run` (`run_pipeline`), its `reason` naming the search. Not for the DLQ: the search would be gone.
- Logs `archaeologist_searched` (`for_run`), `archaeologist_records_changed`, `archaeologist_search_failed`, `archaeologist_run_started`, `archaeologist_source_left_out`; no metric (a person's action). `ARCHAEOLOGIST_ENABLED=false` turns it off. Console: `components/Archaeologist.tsx`, `lib/runForm.ts` (`found`). Map: `docs/features/archaeologist.toml`.

### Starting a pipeline from a job: `start_pipeline`

`start_pipeline(name, *, records=None, params=None, rate_limit=None)` (`core/pipeline_starts.py`,
exported from `reflowfy`) called from a transformation or `define_destination` asks for a child
run of another pipeline **once this job succeeds**. `records=` for a `PushPipeline` (its pushed
input), params only for any other pipeline. The parent's params are not passed on.

- **Refused in `define_transformations`**, which runs before every step (`ORIGIN_DEFINE_TRANSFORMATIONS`).
- **Checked and copied at the call** (`_json_copy`: a later step changed the child's records; NaN and Infinity are refused, as PostgreSQL would refuse the row) (`check_target` + `request_start`): registered (a target not in the registry triggers one project discovery per process first — `reflowfy test` on one file, or a pytest that imported only the parent, had not loaded it; `reflowfy test path/to/file.py` itself discovers the project and offers only that file's pipelines, importing a file outside the project on its own), push vs not, `records`
  not inside `params`, params JSON and valid for the target (`validate_parameters` as `/run`),
  records non-empty and JSON (the error names the position, never the value), at most
  `PIPELINE_START_MAX_RECORDS` (10 000) records per run per job, and the chain no deeper than
  `PIPELINE_START_MAX_DEPTH` (10). `PipelineStartError` is a `PipelineError` and a `ValueError`,
  so no retry retries it.
- **Buffered per job** (`core/start_buffer.py`, a `ContextVar` like `count_retries`):
  `collect_starts(depth)` around the job in `execute_job`. Requests with the same (target,
  params, rate_limit) become one run, records concatenated (per-record steps: completion
  order). The retry engine enters `attempt_scope()` around every attempt, so a retried or
  `on_error="skip"`ped call asks once. Requests made in `define_destination` carry
  `ORIGIN_DEFINE_DESTINATION` and are dropped before the dedup re-resolution calls it again.
- **Saved with the job**: `JobStore._write_job_row` inserts `pipeline_starts` rows (status
  `pending`, `depth` = the job's + 1) in the transaction that marks the job `completed`, fenced
  by the claim. The row's PK is the child's execution id, `uuid5(job_id + group_key)`
  (`child_execution_id`), and the insert is `ON CONFLICT DO NOTHING`, so a job run twice starts
  each child once. A job that fails, is dropped (`SkipJob`, empty) or is fully deduplicated
  starts nothing (`pipeline_starts_dropped`); a partly deduplicated one keeps its starts.
- **Started by the manager**: `reflow_manager/start_poller.py` (`PipelineStartPoller`, every
  `PIPELINE_START_POLL_SECONDS`, 2) claims pending rows `FOR UPDATE SKIP LOCKED`, stages each
  with `start.stage_execution(..., rate_limit, parent_execution_id, depth)` and marks it
  `started` in one commit, then `start_in_background`. Runtime params are the row's params plus
  `records`. A child that cannot start (pipeline gone, params no longer valid) is marked
  `failed` with `error`; the parent job is not affected. `executions.depth` reaches the jobs as
  `metadata["pipeline_depth"]` (planner), read by the worker's `_depth_of`. The row's `records`
  are cleared when the child's plan is complete (`mark_plan_complete`; the jobs hold them then) and
  `records_count` stays. The retention sweep deletes settled rows once the parent execution is gone,
  finished `dlq_jobs` after `EXECUTION_RETENTION_HOURS` and `dlq_jobs_archive` after
  `DLQ_ARCHIVE_RETENTION_HOURS` (720; 0 keeps), in chunks (`run_requests_purged`).
- Observability: `pipelines_started` info log (`Asked to start X (n run(s), m records)`),
  `started_pipelines: {target: {runs, records}}` in the job's `stats`,
  `reflowfy_pipeline_starts_total{pipeline, target, status}` with status `requested` /
  `dropped` (worker) and `started` / `failed` (poller), `pipeline_started` /
  `pipeline_start_failed` logs on the manager. Tests: `tests/unit/test_pipeline_starts.py`,
  `test_pipeline_starts_worker.py`.

**`pipeline_destination(name, *, params=None, rate_limit=None)`** (`destinations/pipeline.py`,
exported with `PipelineDestination`) is the same thing as a destination: the records the job
sends become the pushed input of a run of that `PushPipeline`. Built (and its target checked)
in `define_destination`; `send` adds one request with origin `destination` through
`request_start` (same limits, same commit with the job); `health_check` is True;
`identity_config` is `{pipeline, params}` (not the rate limit). Returning a **bare `PushPipeline`
class** from `define_destination` (alone or in a list) is `pipeline_destination(cls.name)`
(`fan_out.as_destination` → `_push_pipeline_target`). It works in `fan_out` and from a
`@destination(per_record=True)` function: records routed to the same target and params group
into one run. Tests: `tests/unit/test_pipeline_destination.py`, the `pipeline_destination`
cases in `test_pipeline_starts_worker.py`.

**Where it shows.** `reflowfy.testing`'s `execute` wraps each job in `collect_starts()`:
`JobResult.started_pipelines` / `PipelineResult.started_pipelines` (grouped `StartRequest`s,
none for a failed or dropped job). When the records go to the capture (or are not sent), the
job's `PipelineDestination`s — found through `destinations_for` on a record destination — are
asked as their send would (`runner._would_start`), so a test and a `--dry-run` see them too.
**`reflowfy test` runs them, at the call (default since 2026-12-09).** `run_pipeline_test`
installs `start_buffer.follow_starts(follow_start)`; `request_start` calls the follower after
its checks (`StartBuffer.root().followed` keeps each request), and `follow_start` runs the
target right there as a nested preview (`run_pipeline_test(depth=…)`, the manager's params:
defaults + `records`), indented under `↳ start_pipeline → X (depth n, k records)`. Children
run one at a time per calling depth (lock, not per process: a grandchild is asked from a
child's thread while its caller waits); the cassette `Session.nested()` gives the job state
back; the depth limit is the real `PIPELINE_START_MAX_DEPTH` check (`execute(depth=)` →
`collect_starts`). While a follower is set, a `timeout=` does not count the time a
followed run takes inside the call (`core/async_utils.wait_for`, used by
`RecordTransformation._call_one` and `RecordDestination._call_async`; `request_start` wraps the
follower in `timed_follow(depth)`, counted by one `FollowClock` per calling depth, a run still in
progress included). Per depth, not per call: `start_pipeline` is sync, so a child run blocks the
loop and every sibling record of that depth waits on it too. The child never trips a step's
timeout, the step's own time still does. A cancelled call cancels its work. Clocks and the per-depth locks
are process-wide, keyed by depth only: fine for one `reflowfy test` run per process, wrong for
two unrelated runs at once in one process. Each child logs `pipeline_start_followed`. A
child's failure fails the command (`BatchReport.tree_ok`, `--fail-fast` too; log
`pipeline_start_follow_failed`), not the job that asked. `start_notes(job)` compares
`JobResult.followed` with `started_pipelines` and notes (yellow, `--json` `start_notes`, log
`pipeline_start_divergent`) where production differs: calls merged into one run, or none for a
failed/dropped job or a failed step attempt. `--json` nests `children` per batch. The worker,
`reflowfy.testing.run_pipeline` and fixtures never follow (fixtures say so, log `pipeline_start_follow_skipped`); `--no-follow-starts` restores the
old listing (`→ would start X (N records, params …)`). With it on, that line reads
`→ production would start X`. Tests: `tests/unit/test_cli_follow_starts.py`. A fixture's `expected` holds `started_pipelines` per job
(target, params, rate limit, records) and `diff_fixture` compares it only when the fixture has
the key, so fixtures saved before it still match. `/executions/{id}/stats` has `depth` and `child_pipelines:
{counts: {status: n}, runs: [...]}` (the first 100 `pipeline_starts` rows through `public_row`,
records as a count, plus the child execution's `state`). Tests:
`tests/unit/test_pipeline_starts_surfaces.py`; E2E `tests/e2e/test_start_pipeline.py`
(`e2e_start_parent` → `e2e_start_child` with records and `e2e_start_plain_child` with params,
`e2e_start_via_destination`, `e2e_start_bad_call`); distributed + chaos
`tests/e2e_distributed/test_start_pipelines.py` (`dist_start_parent` → `dist_start_child`).

### Typed records and hook returns

`reflowfy` exports the names a pipeline author needs to annotate a hook without a deep import: `Record` (`Dict[str, Any]`), `Records` (`List[Record]`), `Transformations` (`Sequence[BaseTransformation]`), `Destinations` (one destination, a bare per-record class, or a sequence of them — what `define_destination` returns), plus `BaseSource` and `BaseDestination`. `Record`/`Records`/`TypedRecord` live in `core/types.py`; `Transformations` beside `BaseTransformation` in `transformations/base.py` (so `core` never imports transformations).

**Top-level exports.** Everything a pipeline author touches is importable from `reflowfy`: connectors (`elastic_source`, `sql_source`, `s3_source`, `id_based_api_source`, `mock_source`, `kafka_destination`, `api_destination`, `s3_destination`, `console_destination`, `fan_out`), `secret`, `RetryConfig`/`JobRetryConfig`, `ExecutionSummary`/`run_pipeline`, and the errors (`PermanentDestinationError`, `SecretError`, `SourceRoundTripError`, `SourceContractError`, `SqlTemplateError`, …), and `AsyncSource` beside `BaseSource`. `s3_source`/`s3_destination` (optional boto3) and `run_pipeline` (pulls in the manager's database layer) load on first use through a module `__getattr__`, with `TYPE_CHECKING` imports so they stay typed; `tests/unit/test_top_level_exports.py` checks every `__all__` name resolves.

They are aliases, not a second generic parameter. The framework's own signatures stay `List[Any]` because a source may yield non-dict records (raw S3 text, scalars), and `List[Any]` accepts a `Records`-annotated override — so `AbstractPipeline` did **not** need an `R` TypeVar next to `P`.

`@transformation` is typed `Callable[[TransformFn], type[BaseTransformation]]` with `TransformFn = Callable[[Any, Any], Any]`. `Any` in every position on purpose: it rejects a wrong-arity function (the mistake that used to reach production as a runtime `TypeError`) without rejecting an author who annotates `runtime_params` with their own params TypedDict — a closed TypedDict is not assignable from `Dict[str, Any]`.

**Prefer `@transformation` over subclassing `BaseTransformation` whenever a
pipeline's own params type should be checked inside the transformation.**
`BaseTransformation.apply(self, records, runtime_params: Dict[str, Any])` can't
be narrowed on a subclass to a specific params TypedDict — mypy/pyright reject
that override as an LSP violation (a parameter type may only widen, never
narrow). A `@transformation`-decorated function has no such override relationship,
so it can be annotated with the pipeline's real params type and get full
checking — mypy validates a function's body against its own annotations
regardless of what the decorator turns the name into afterward:

```python
class ElasticTestParams(RuntimeParams, total=False):
    filter_status: Annotated[NotRequired[Literal["active", "inactive"]], Param(default="active")]

@transformation("enrich_processing_info")
def enrich_processing_info(records: Records, runtime_params: ElasticTestParams) -> Records:
    runtime_params["filter_staus"]  # mypy: TypedDict has no key "filter_staus" — caught
    ...
```

Reach for a `BaseTransformation` subclass only when the transformation needs
its own constructor state (e.g. `FilterByStatus(allowed_status="active")`) —
a plain function can't carry that.

**`TypedRecord[T]`** (`core/types.py`) is the shaped record: a generic TypedDict `{"data": T}`. Describe what the source returns (`class Order(TypedDict)`), annotate with `List[TypedRecord[Order]]`, and subclass it for keys transformations add (`class TaxedOrder(TypedRecord[Order]): tax: NotRequired[float]`). It is a new name, not a change to `Record`: a TypedDict is closed, so `Record` must stay `Dict[str, Any]` or every transformation that adds a key breaks. `typing_extensions.TypedDict` because a generic TypedDict needs it on 3.10.

The package ships `reflowfy/py.typed` (PEP 561), so installs are type-checked by consumers. It is registered in both `[tool.setuptools.package-data]` and `MANIFEST.in`.

Where a third-party library genuinely has no types, the suppression is **file-scoped, never repo-wide**, with a header comment naming the library: `destinations/kafka.py`, `worker/consumer.py` and `reflow_manager/dispatcher.py` (aiokafka ships no stubs), and `sources/s3.py` (`reportTypedDictNotRequiredAccess`, because boto3-stubs marks `Key`/`Size`/`ETag` NotRequired). That rule stays live everywhere else on purpose — it is what catches `runtime_params["execution_id"]` subscripting on the all-optional `RuntimeParams`. `boto3.client("s3", ...)` passes every argument explicitly: boto3 is typed by overloads on the literal service name, and a `**kwargs` splat matches none of them, making the client and everything derived from it Unknown.

### Validating records at runtime

The same TypedDict is checked against the real records with pydantic (`core/record_validation.py`), opt in, on the pipeline class:

```python
class OrdersPipeline(AbstractPipeline[OrderParams]):
    record_type = TypedRecord[Order]   # checked right after fetch()
    on_invalid_record = "skip"         # "fail" (default) fails the job
    validate_steps = True              # check each step's output against its return annotation
```

- **Validate only, strict.** Records are never replaced by pydantic's output: it would coerce (`"3.5"` → float) and silently drop undeclared keys. Strict means what passes is what the annotated code sees; an `int` still passes as `float`. Undeclared keys do not fail. One `TypeAdapter(List[T])` per type, cached; ~2.7 µs per record.
- **After fetch** (`job_runner.check_record_type`): runs before `define_transformations`, which then sees only the kept records. `"fail"` raises `RecordValidationError` (a `PipelineError`): `record 3 of 50 does not match TypedRecord[Order]: data.amount: missing`. `"skip"` drops them the way `SkipRecord` does, reason `invalid data.amount: missing`. The check is reported as an `AppliedStep` named `record_type` with `mode="validate"`, so the worker and `reflowfy test` show its time and skips with no extra code.
- **After each step** (`validate_steps`, `transformation_runner._check_step_output`): the promised type comes from `step_output_type` — an explicit `output_type` class attribute (a record type, not a list; how a `BaseTransformation` subclass declares one), else the `@transformation` function's `-> List[X]` (or `Tuple[X, ...]`) or the per-record function's `-> X | None`. `-> Records`, `List[Any]`, a `dict` type, no annotation or an unresolvable forward reference: unchecked. A mismatch is a bug in that step, so it **always** fails the job with `StepOutputError` (a `TransformationError` naming the step and `culprit_index`), whatever `on_invalid_record` says.
- Reasons and messages name a field path and pydantic's error type, never a value; list positions inside a record become `[]` (`data.items[].price: float_type`) so reasons group.

Observability: a skip is the existing record-skip path — `records_skipped`/`record_skip_reasons` in the job's `stats`, the `… skipped N records` log line, `reflowfy_records_skipped_total{transformation="record_type"}`. A failure is an ordinary `failed` job whose `error_type` (stats and `reflowfy_jobs_failed_total`) is `RecordValidationError` (bad source data) or `StepOutputError` (a step broke its contract), so the two are told apart from each other and from other failures. Worked example: `pipelines/typed_records_pipeline.py` (`reflowfy test typed_records`); tests: `tests/unit/test_record_validation.py`.

### Decorators (the authoring surface)

Two decorators, granularity as a keyword (the same word `api_destination(per_record=True)` uses):
`@transformation` (batch) / `@transformation(per_record=True)` (`transformations/decorators.py`)
and `@destination(per_record=True)` (`destinations/decorators.py`). Both work bare or called; the
name defaults to the function's `__name__` (it is the metric label and must stay unique — the
registry raises on a duplicate). Knobs are keyword-only and the same everywhere: `name`,
`per_record`, `concurrency`, `timeout`, `on_error`; ones that cannot apply raise `TypeError` at
decoration (`concurrency`/`on_error` on a batch step; `concurrency` on a per-record `def`; `timeout` on any `def`;
`timeout` on a sync router). Typing is `@overload`s on `per_record: Literal[...]`.

- A per-record **`def`** builds a `SyncRecordTransformation` (`transformations/base.py`, a
  `RecordTransformation`): records in order in one `asyncio.to_thread`, every per-record rule
  (None/list/SkipRecord/on_error/contract) via `core/record_steps.call_each_record`; reported
  `mode="per_record"`, `concurrency=None`. A per-record `async def` is the concurrent
  `RecordTransformation` as before.
- **Bare steps.** `define_transformations` may list a decorated class (`[add_tax, mul(factor=2)]`)
  and `define_destination` may return a `RecordDestination` class: `as_transformations` (the runner's `resolve()`) / `fan_out.as_destination` build them, so a missing
  required option raises there. `Transformations` is `Sequence[BaseTransformation |
  type[BaseTransformation]]`. Any new consumer of `define_transformations` output must go through
  `as_transformations`.
- **Removed (2026-11), no deprecation period:** `@record_transformation`, `@record_destination`,
  `@source("x")`, `@destination("x")` without `per_record`, `source_registry`/`destination_registry`
  and `reflowfy/sources/decorators.py`. A reusable source/destination config is a plain function;
  `@destination` without `per_record=True` raises `TypeError`. Scaffolding writes plain functions.
- No new job state or metric: a pure API change. Tests: `tests/unit/test_decorator_api.py`.

### Async transformations

A transformation may be a coroutine. The per-job core is async
(`run_job_records_async` / `apply_transformations_iteratively_async`) and the worker awaits it on
its own event loop; the sync `run_job_records` that
`reflowfy test` calls drives the same coroutine through
`core/async_utils.run_coroutine_sync` (one loop per job; on a helper thread when a loop is
already running, e.g. inside FastAPI). Three kinds of step, freely mixed in one chain:

- **sync** (`apply`): run in `asyncio.to_thread`, as are `source.fetch`, `define_transformations`
  and `define_destination`. The loop must stay free: a blocked loop starves aiokafka's heartbeat,
  the group rebalances and the job runs twice.
- **async** (`AsyncTransformation.apply_async`, or `@transformation` on an `async def`): awaited.
  `AsyncTransformation.apply` still works for sync callers. It is a separate method name
  because overriding sync `apply` with an `async def` is an LSP error.
- **per_record** (`RecordTransformation.apply_record`, or `@transformation(per_record=True,
  concurrency=, timeout=, on_error=)` on an `async def f(record, params) -> record | list[record] | None`;
  on a plain `def` it is `SyncRecordTransformation`, records in order in one thread, see "Decorators"): every record
  awaited, `concurrency` at a time (default `TRANSFORM_CONCURRENCY`, 16) by a fixed pool of
  workers, not a task per record. Order is kept, `None` drops the record, the first failure
  cancels the rest and raises `TransformationError` with the exact `culprit_index` (via
  `RecordFailure`) — or, with `on_error="skip"`, drops that record instead (see "Dropping a
  record") — `SkipJob` from any record drops the job, and `raise SkipRecord("why")`
  drops just that record *with* a reason (see below). It must return **one record (a `dict`,
  so `Record`/`TypedRecord`), a `list` of records, or `None`**. A list replaces the record
  in place with those records (one in, many out: explode an order into its items; `[]` drops
  it like `None`; `records_out` counts them all), and `validate_steps` reads `-> List[X]` /
  `-> X | List[X] | None` as record type `X`. A tuple, string, scalar or a list holding a
  non-dict fails the job with `record N: RecordContractError: returned tuple; a per-record
  step returns a record, a list of records, or None` (`returned list with str at position 2;
  …` for a bad element) — a contract error, so `on_error="skip"` does not hide it. (Until
  2026-11 a list failed the job too; the type checker still sees `Sequence[Mapping]` in
  `RecordTransformFn`, so `-> List[TaxedOrder]` type-checks.) Subclass it for a client shared by
  the step's records: `setup()` / `teardown()` run once around them. An `httpx.AsyncClient`
  costs ~40 ms of CPU to build, so one per record is slow *and* stalls the loop.

Steps stay sequential (re-resolution reads what earlier steps wrote to `runtime_params`), and the
concurrent records of one step share `runtime_params`: read it, don't write it. Retries and rate
limits on remote calls are the author's job; the framework only caps concurrency and the
per-record timeout. Don't keep async clients at module level: `reflowfy test` and local mode use
a new loop per job. A source may be async too: `AsyncSource.fetch_async` (see "Custom sources").

**Async pipeline hooks.** `define_transformations`, `define_destination` and
`should_apply_transformation` may be `async def`: `core/async_utils.call_hook` awaits a
coroutine function and runs anything else in a thread (and awaits an awaitable a sync
wrapper returns), at every call site — the transformation runner, `job_runner`, the
worker's re-resolution after dedup, and `get_transformation_names` (`call_hook_sync`). The base
signatures return `X | Awaitable[X]` so an async override type-checks. The other hooks
(`SYNC_ONLY_HOOKS`: `define_source`, `define_jobs`, `define_parameters`,
`define_rate_limit`, `on_execution_*`) are called synchronously, so `PipelineMeta` raises
`TypeError` at class definition for an `async def` one. Before this an async
`should_apply_transformation` returning False was ignored (`bool` of a coroutine is True)
and the other two failed with unrelated `TypeError`s. Tests:
`tests/unit/test_source_and_hook_contracts.py`; E2E `tests/e2e/test_streaming_source.py`.

**Blocking.** A `timeout` (per record, or for the whole batch of an `async def`) only ends an `await`. `LoopWatch` (`core/async_utils.py`) measures how long each async step held the loop (up to 50 ms short per hold; under 0.1 s not counted); a second in all, or half the step's own `timeout`, logs the warning `step_blocks_event_loop` and puts `blocked_ms` on the step in `stats.steps` (a failed step has only the log line): the records beside the blocking one time out in its place. An `AsyncTransformation` subclass has no `timeout` knob (the attribute may be its client's). Map: `docs/features/step-timeout.toml`.

Observability: `AppliedStep.mode` / `.concurrency` (worker debug log, `reflowfy test -v`);
per-step durations stay in `JobStats.transformation_times`. Running a step async adds no job
state or metric: its outcomes are the existing ones (the one new counter is for `SkipRecord`, see
"Dropping a record"). Tests: `tests/unit/test_async_transformations.py`,
`tests/e2e/test_async_transform.py` (the mock API counts lookups in flight),
`tests/e2e_distributed/test_async_pipelines.py` (`dist_async`, per-job peak from the sink).

### Authoring transformations: options and `should_apply_transformation`

**Options.** A `@transformation` function's parameters after
`(records|record, runtime_params)` are options, given as keyword arguments when the step is
built and passed to every call: `def multiply(records, params, *, factor)` is used as
`multiply(factor=2)`. The constructor binds them against the function's signature
(`inspect.signature(...).bind`, signature taken once at decoration), so an unknown or missing
option raises `TypeError` naming the transformation inside `define_transformations`, not
mid-job; they are kept on the instance as `.options`. `TransformFn` is
`Callable[Concatenate[Any, Any, ...], Any]` (the per-record one returns `X | Awaitable[X]` with X =
`Mapping | Sequence[Mapping] | None`, `Mapping` so a TypedDict return is accepted): it still
rejects a function with fewer than two positional parameters, and admits the options.
`validate_steps` keeps reading the function's return annotation (`decorated_function`).

**`should_apply_transformation(transformation, runtime_params, records)`** (a pipeline method,
default yes) is asked before each step, in a thread like other sync user code, with the records
as they are at that point. A declined step keeps its position — it counts as applied, so
re-resolution never offers it again (append-only rule, enforced: a re-resolution that drops or renames a step that already ran fails the job with a `TransformationError`) — and is reported as an `AppliedStep`
with `mode="skipped"` (`SKIPPED_MODE`), `records_in == records_out`, `duration` = the hook's
time; it is not run and not validated. The hook is not called at all when the pipeline does
not override it (no thread hop). None fails the job, it is not a no. If it raises, the job fails with a `TransformationError`
naming the step ("should_apply_transformation raised KeyError: …"); `SkipJob` drops the job.
Observability: info log `transform_declined` from the runner (so the worker and
`reflowfy test` both have it), the worker's existing `transform_applied` debug line with
`mode=skipped`, `reflowfy test` prints `– <step>  not applied (should_apply_transformation
declined it)` at any verbosity and `"mode"` per step in `--json`. No job state or metric: the
job's outcome is unchanged. Tests: `tests/unit/test_transformation_authoring.py`.

### Dropping a record

`raise SkipRecord("why")` inside a per-record transformation drops that one record; the job goes
on. Returning `None` drops it silently (a filter); `SkipRecord` keeps the reason. The step
returns its skips beside its records (`RecordTransformation.apply_records` → `RecordResults`), so
nothing is stored on the shared transformation instance. Raised from a sync or whole-batch async
step it fails the job saying to use `@transformation(per_record=True)` (there is no "current record"
there). `@transformation(per_record=True, on_error="skip")` (subclass form: `on_error = "skip"` class
attribute, checked at class definition; the decorator checks its value at decoration) drops a
record whose call raised — a timeout included — through the same path, reason
`type(exc).__name__` (never the message: it can carry record values, and reasons are counted),
the same semantics as `@destination(per_record=True)`'s `on_error`. `"fail"` is the default; `SkipJob` and
`SkipRecord` keep their meaning either way, and a wrong return type still fails. Observability: `AppliedStep.skip_reasons`; the worker logs `Job <id>: <step> skipped N
records ('reason' xN, …)`, stores `records_skipped` and `record_skip_reasons` in the job's
`stats`, and counts `reflowfy_records_skipped_total{pipeline, transformation}` — a new counter,
because a record outcome has no place on the per-job `jobs_processed_total` and adding a label to
`records_processed_total` would break its existing series. Reasons are counted, so they must be
short fixed phrases: at most 20 distinct per step (the rest go to "(other reasons)"), 200
characters each. `reflowfy test` shows them too (`--json`: `records_skipped` and `skip_reasons` per step).
**`extra=` on both** (`SkipRecord("why", extra={"user_id": 7})`, `SkipJob("why", extra={...})`,
keyword-only, kept as `.extra`): the place for per-record values the counted reason must not
hold. A `SkipRecord` with `extra` also logs a `record_skipped` info line of its own
(`log_record_skipped` in `core/record_steps.py`, called from `call_each_record`: fields `transformation`, `record_index`, `skip_reason` + the
extras, inside the job's `log_context`); without `extra` nothing changes (no per-record volume).
A `SkipJob`'s extras ride on `runtime_params["skip_extra"]` (reserved, like `skip_reason`) to the
worker's and `reflowfy test`'s `job_dropped` line. `skip_log_extra` merges them: framework
fields keep their names, and a user key that clashes with one or with a `LogRecord` attribute
(`message`, `name`…, which would make the log call raise and fail the job) becomes
`labels.<key>`. Logs only — not in `stats`, not a metric label. Tests:
`tests/unit/test_skip_extra_logging.py`. `reflowfy test` also logs both skips with the worker's events (`records_skipped`, `job_dropped`, plus `jobs_dropped` in `--json`), so `LOG_DESTINATION=elastic` ships them from a CLI run as `service.name: cli`. That works because `ElasticLogHandler` registers `close()` with `atexit` itself and drains its queue there: left to `logging.shutdown`, urllib3's own exit hooks emptied the client's pool first and a short process shipped nothing.

### Setting failed records aside (`record_key`, `on_error="keep"`)

`on_error="keep"` on a per-record transformation: a record whose call raised is stored, the job sends the others and completes, and `POST /executions/{id}/retry-failed-records` runs only those again. `record_key = "order_id"` on the pipeline (looked up under `data` too, dots allowed) puts `(order_id 123)` beside the record's position in every step error, log line and job row. User page: reflowfy-docs `docs/operations/failed-records.md`.

- **A kept record is the one that was fetched**, so running it again runs the whole chain. `execution/kept_records.py` `Lineage` follows records from step to step (by object identity through a batch step); a batch step that makes new records, or changes some and leaves out others (it may have added them up), ends that, and a later failure then fails the job, saying so (`UNTRACED`; `LATE` for a step `define_transformations` listed only after the first one ran). With the record goes all that came of it: its exploded siblings and the `start_pipeline` requests made while working on it (`start_buffer.tracking_records`).
- **The job fails instead** when all its records failed (a `SkipJob` after that does not hide it), more than `MAX_KEPT_PER_JOB` (100) did, or `worker/failed_records.check_room` refuses (1 MiB a job; 10 000 records or 100 MiB a run; not JSON) — asked before the send. The limits are the job's: over all its steps, and for a job sent in slices over all of them (`stored_so_far`), whose last slice tells that every record failed. A `RecordContractError` is a bug, never kept.
- **Stored in the commit that finishes the job** (`JobStore._write_job_row`; per slice in a parked job): table `failed_records`, PK `(job_id, position)`, contents deferred and cleared by the retry. A job dropped with `SkipJob` stores them too. One that fails, is retried by `job_retry` or waits for another's records calls `JobStats.forget_kept()`: it runs again whole. `executions.records_failed` counts the waiting ones; `records_in` leaves them out (the job that runs them again counts them).
- **The retry** (`reflow_manager/failed_records.py`) locks the execution row, copies each original job with a `StaticSource` of its records (`literal`: data, never templates), at most `MAX_RETRIED` (1000) a call (its `pushed_records` narrowed to those `record_key` names, `_pushed_for`), and reopens the run in the same commit. One that fails again is set aside again; when it is alone in its job, that job fails and `/retry-failed` runs it. 409 while paused or planning.
- Not in ClickHouse (that needs a schema version) and not for destinations. The retention sweep treats a run with waiting records like one with failed jobs. **Manager and workers must both know it**: an old worker refuses `"keep"` when it imports the pipeline.
- Observability: `record_failed` (warning, per record), `failed_records_requeued`; `records_failed` in the job's stats and per step; `reflowfy_records_failed_total{pipeline, transformation}`. Map: `docs/features/failed-records.toml`; tests `tests/unit/test_failed_records.py`, `test_failed_records_local.py`, E2E and distributed `test_failed_records.py`.

### Testing user pipelines (`reflowfy.testing`)

The supported way for a pipeline author to test their own pipeline; user guide in
`docs/TESTING_PIPELINES.md`. `run_pipeline(name, params=, records=)` forks the
pipeline and drives `plan_slices` → `run_job_records` (the worker's core, via
`testing/runner.py::execute`), sending to a `CaptureDestination` instead of what
`define_destination` returned (which is still called). `apply_transformation` runs
one step through the real transformation runner. Nothing here is imported by the
services.

- **The outside world** (`testing/cassette.py`): one `Session` at a time patches
  `httpx.HTTPTransport.handle_request`, `httpx.AsyncHTTPTransport.handle_async_request`
  and `urllib3.HTTPConnectionPool.urlopen` (what `requests`, `elasticsearch` and
  `boto3` send through), and wraps `fetch` on every `BaseSource` subclass. Modes:
  `replay` (default; an unanswered request raises `UnmockedCallError`, which
  `execute` re-raises to the test instead of leaving it in `result.error`),
  `record`, `passthrough` (`allow_network=True`). aiohttp has its own patch on
  `ClientSession._request` (`testing/aiohttp_layer.py`, installed only if aiohttp
  imports); its replayed answer is a duck-typed `ReplayedResponse`, because a real
  `ClientResponse` needs private constructor args that change between releases.
  Not covered: raw sockets, DB drivers.
- **`reflowfy test` runs on the same loop**: `cli/commands/test.py::run_batch` calls
  `runner.execute` in a `passthrough` session, passing a `sender` (prints,
  health-checks, sends) and its own `job_logger`. So the preview, `run_pipeline`
  and fixtures cannot drift; like production, a PushPipeline preview's jobs do not
  see the whole `records` list.
- **Which step is running** is told by the transformation runner itself (`watching_steps`, to
  `runner._Watcher`). Frozen/recording steps are swapped in at that step only.
- **Fixtures** (`testing/fixtures.py`, `reflowfy test --save-fixture/--fixture/
  --update-fixture`): the file holds input (`params`, `context`, `jobs`,
  `job_params`), answers (`http`, `source_calls`, `step_outputs`) and `expected`.
  `expected` is computed by *replaying the fixture as saved* (after `--redact`),
  never taken from the recording run, and a second replay must match or recording
  fails naming the fields to `--ignore`. Only what happens after a job's fetch is
  recorded (`Session.in_job`), so planning and the main fetch are not stored twice.
  A frozen step is keyed by its use in the chain (`step_use`: `name`, `name#2`), with its output in
  `step_outputs` and what it wrote to `runtime_params` in `step_params`; recording notes when the
  replay gives other records than the run just recorded.
- **pytest plugin** is the top-level package `reflowfy_pytest`, not
  `reflowfy.testing.*`, on purpose: an entry-point plugin is imported before
  pytest-cov starts, and importing `reflowfy` there would drop every module-level
  line from this repo's coverage. It imports reflowfy lazily. CI does not install
  the project, so `tests/unit/conftest.py` registers the plugin when the entry
  point is absent.
- `reflowfy init` / `new pipeline` write starter tests from
  `templates/*.py.tmpl` (`.tmpl` so linters and type checkers skip them).

Tests: `tests/unit/test_testing_{toolkit,cassette,aiohttp,fixtures,pytest_plugin}.py`
(the cassette tests record against a real localhost server through each client;
the plugin tests scaffold a project and run pytest in it).

### API destination: per job or per record

`define_destination(records, params)` runs once per job and returns one destination; the
worker calls `send(records)` once. `kafka_destination` already writes one message per
record. `api_destination` by default sends **one request per job** with `body=` verbatim
(build it from `records`). `api_destination(url=".../users/{user_id}", per_record=True)`
works like Kafka instead: one request per record, the record as the body (`body_field="x"`
sends only `record["x"]`), and `{field}` placeholders in the URL filled
from each record, URL-encoded (a missing field, a None in the path, or a segment that becomes
`.` or `..` fails the job, not retried). An endpoint should still be idempotent: a job run
again sends its records again. Errors name the record's
position (`record 2 of 3: HTTP 404 …`), never its contents. Query params are per record
too: `{field}` placeholders in `params=` values are filled from each record (`"{field}"`
alone keeps the value's type, so a list repeats the param; httpx does the encoding), and
`params_field="query"` merges the dict in `record["query"]` over `params` (`None` value
removes a key) and leaves that field out of the body. Same failure rule as the URL: a
missing placeholder field or a non-dict `params_field` fails the job before its request.
Without `per_record=True` a placeholder raises when the destination is built, and a POST/PUT/PATCH with no body logs `api_request_without_body` once per method and host. Its `identity_config()` is the whole config. No `dedup_identity` needed: the records are not
in the config.

**Errors (behaviour change, 2026-11).** A redirect (never followed) or a 4xx other than 408/425/429 raises
`PermanentDestinationError` (`destinations/base.py`, a `DestinationError` subclass) and is
**not retried** — it used to be retried `max_attempts` times. 5xx, 408/425/429 and connection
errors are retried; a 429/503 `Retry-After` (seconds or HTTP date, `core/http_errors.py`) replaces
the backoff, kept between `min_wait_seconds` and `max_wait_seconds` (`DestinationError.retry_after`,
read by `RetryConfig.wait_for`). Messages carry no response body: `HTTP 404 Not Found
(application/json, 812 bytes)` (`describe_response`); the body is a debug log, 200 characters
(`log_response_body`). The `id_based_api` source formats its errors the same way. The health
check probes once more after `health_retry_delay` (1 s) before failing, and in a pool a healthy
result is cached 30 s per `health_key()`. Tests: `tests/unit/test_api_destination_errors.py`. Headers are per record too: a `headers` value with a
`{field}` placeholder is filled per request (the others ride on the client), or `headers=` is a
function `record -> {str: str} | None` (per-record mode only; kept off `config`). A request
passes `headers=` to httpx only when it has its own. Tests:
`tests/unit/test_api_destination.py::TestPerRecord`, `test_destination_pool.py::TestPerRecordHeaders`.

**A send that goes wrong (behaviour change, 2026-12-22).** `docs/features/breaking-points.toml`, numbers in `docs/perf/breaking-points.md`:
- *Retries are per request* in per-record mode (three attempts used to be shared by the job, so
  three records' one-off errors failed 1000). Only inside the destination's own
  `send_with_retry` (`delivered.in_one_send`); a bare `send()` is one attempt. The error of a
  request out of attempts carries `retried_by`, so the outer retry leaves it; a subclass's own
  error is still retried there. Log `api_requests_retried` (`requests`, `requests_retried`) once
  per job; the `step_retry` lines are `debug`.
- *The status decides.* A 2xx whose body stalls, is cut off or cannot be decoded is written
  (`_answered`; warning `api_response_body_error`, once per job). It used to be sent again.
- *Deadline.* `timeout` is per socket step, so a whole request also ends after
  `TOTAL_TIMEOUT_FACTOR` (5) × `timeout`: all the steps before the answer's first byte fit in
  that, so only an answer that trickles in is cut. A health probe has 5 s per step, 10 s in all.
- *Built before sent.* URL, params, headers and the JSON body of every record are made in one
  thread before the first request; a record JSON cannot encode is a `ValueError` naming its
  position. The job's bodies are all in memory at once. A `headers=` or `key=` function
  therefore runs in a thread.
- *The client* keeps no cookies, shares one TLS context per process (`_ssl_context`, keyed by
  `SSL_CERT_FILE`/`SSL_CERT_DIR`) and has no connection limit of its own: it is shared by jobs
  of any concurrency.
- A URL whose *host* holds a placeholder is not probed (debug `health_check_skipped`).
Tests: `tests/unit/test_send_safety.py`; E2E and distributed `test_send_safety.py`.

**No `concurrency=` on the destinations (removed in 1.1.4).** `kafka_destination` sends a
job's messages as **one batch**: every message is handed to `producer.send()`, then all the
ack futures are awaited together (`asyncio.gather`), so aiokafka batches them. Order on a
partition is kept — aiokafka mutes a partition while its batch is in flight
(`aiokafka/producer/sender.py`). A message refused on hand-over stops the loop; every future
already handed over is still awaited; the error names `record N of M`. Measured on a local
broker (1000 messages, 3 topics): 27–38 ms batched vs 259–725 ms at the old default of one
ack at a time, and faster than the old `concurrency=16` (42–46 ms). There is no dedicated
guard for the old `concurrency=` argument any more: like any setting AIOKafkaProducer does
not take, it is dropped with a one-time `ignoring producer setting` warning, logged when the destination is built, with the closest name. A
per-record `api_destination` keeps its `RequestBudget`'s number of requests in flight — set by a
`@destination(per_record=True)`, else `default_record_concurrency()` (`TRANSFORM_CONCURRENCY`, 16) —
through `core/async_utils.for_each_concurrently`, so requests may land out of order. Tests:
`tests/unit/test_destination_concurrency.py`; E2E
`tests/e2e/destinations/test_api_destination_per_record.py` (the mock webhook's
`/items/<run>/<id>` counts requests open per job; the pipeline's `concurrency` param wraps the
destination in a `@destination(per_record=True)` with that limit) and `test_kafka_destination_concurrency.py`
(real broker: exactly-once and each job's order with batching); distributed
`tests/e2e_distributed/test_destination_concurrency.py` (`dist_per_record`, sink `PUT /record/…`).

**Per-record templates — one engine.** `core/record_templates.py` (`fill`, `fill_value`,
`lookup`) is the only `{field}` filler: Kafka `headers=`/`key=`, API `url`/`params`/`headers=`.
`{data.region}` walks nested dicts (a key containing the dot wins first); only `{` + dotted
identifier + `}` is a placeholder, nothing is evaluated (not `str.format`). A missing field
raises `TemplateError` (a `ValueError`: not retried) — `"<owner>: <what> placeholder {f} has no
matching field on record N of M"`. Both destinations build every record's templates **before
the first send**, so a bad record writes nothing (the API used to fill each request lazily and
had sent the records before it).

**Kafka value, key, headers.** `value_field="data"` sends `record["data"]` as the message
value. `key=` sets the
message key per record: a template (`"{customer_id}"`) or a function `record -> str | bytes |
None`; like headers it is not in `identity_config()`, a template is `config["key"]`, a function
stays off `config`. `kafka_destination(headers=...)` sets message headers: a `{name: str}`
mapping, `{field}` placeholders filled from each record (`{"tenant": "{tenant_id}"}`), or a
function `record -> {name: str | bytes | None} | None` for anything computed. Headers for every
record are built before the first send, so a missing field or a function that raises fails the
job (`ValueError`, not retried) with nothing written, naming the record's position, never its
contents. They replace a metadata header of the same name (`reflowfy test` passes slice params
as `metadata`). A static mapping is `config["headers"]` only when set; a function is kept off
`config` (its repr is an address, like `ssl_context`). Neither is in `identity_config()`:
headers describe the message, not where it goes, so adding them does not change the dedup hash.
A `key="{customer_id}"` template of a None is **no key** (it was the text `None`, all on one
partition). A message over `max_request_size` (aiokafka's rule: key + value + overhead, before
compression, headers not counted) raises `PermanentDestinationError` naming the record before
any message is sent; the broker's own limits (`message.max.bytes`) only show at the ack.
Tests: `tests/unit/test_kafka_destination_send.py::TestHeaders`; E2E
`tests/e2e/destinations/test_kafka_destination_headers.py` (real broker: static, function and
missing-field modes of `e2e_kafka_headers_test`, topic `e2e-kafka-headers`).

### IBM MQ destination

`ibm_mq_destination` (`destinations/ibm_mq.py`, extra `reflowfy[ibmmq]`): one persistent JSON message per record on one queue. It uses IBM's `ibmmq` package, which loads IBM's C client (`libmqm_r.so`). **That library is not in the wheel or the base image** (its licence is IBM's): a project adds the MQ redistributable client to its own Dockerfile and `LD_LIBRARY_PATH`. Both load on the first connection, never on import.

- **Units of work.** Messages are put under syncpoint, asynchronously, and committed together: at most `UNIT_MESSAGES` (500) or `UNIT_BYTES` (16 MiB). `MQSTAT` is read before the commit, or an asynchronous put that failed is lost silently. Any error backs out, since a disconnect commits. A retry (and `/retry-failed` with dedup) goes on from the first unit not written; only a connection lost, or a job stopped, at the moment of the commit can write a unit twice (a job stopped earlier backs its unit out: `_Stopped`).
- One connection per queue manager and credentials (the pool's), and **one daemon thread per connection that makes all its calls**, never `run_in_thread`: a unit of work belongs to the connection, and a queue manager that stops answering holds a call for minutes (the channel's heartbeat interval), which would use up the threads every other job needs. The queue is opened per unit (a connection may hold only `MAXHANDS`, 256, open).
- **Nothing is added to a message that the author did not ask for**: any property adds an RFH2 header, which older applications read as part of the body. So the job's metadata is not sent, and the put runs with no current span (`ibmmq` adds `traceparent` by itself otherwise).
- **IBM's client cuts what does not fit and says nothing** (a setting over its field's length, a text at its first NUL) and reads a property's text in the process's locale: so `_LONGEST` and the NUL checks refuse it, and `SMPO.ValueCCSID` is 1208. Check any new setting the same way.
- `_PERMANENT_REASONS` are the MQRC codes that a retry cannot fix (unknown queue, not authorized, too big). A full queue is retried.
- MQ needs a writable data folder (`MQ_OVERRIDE_DATA_PATH`; a temporary one is made where HOME is not writable, as on OpenShift: without it every connect fails with 2009), and never gives up on a server that accepts the connection and does not answer: `MQRCVBLKTO` (set to 10 unless the environment has it) ends that after 20 s, `CONNECT_TIMEOUT_SECONDS` (30 per server of `conn_name`) stops waiting whatever the client does.
- `reflowfy.testing` refuses the connection in replay mode, as Kafka's (`connected.connection_guard`, which refuses every `ConnectedDestination` that does not say its client is mocked: a test machine need not have IBM's client).
- Log `ibm_mq_sent` (debug: `messages`, `units`); the rest is the send step's own observability.
- Tests: `tests/unit/test_ibm_mq_destination.py` (a fake client); E2E `tests/e2e/destinations/test_ibm_mq_destination.py` and distributed `test_ibm_mq_destination.py` on a real queue manager (`e2e-ibm-mq`, queues in `tests/e2e/ibm_mq.mqsc`), read over MQ's REST API (`tests/e2e/ibm_mq_queue.py`), so the host needs no IBM client. `e2e_lib.sh` `add_ibm_mq_client` puts the client into the e2e base image with the documented step (`scripts/e2e_ibm_mq_client.dockerfile`). Map: `docs/features/ibm-mq-destination.toml`.

### RabbitMQ destination

`rabbitmq_destination` (`destinations/rabbitmq.py`, extra `reflowfy[rabbitmq]`, in the base image, a lazy top-level export) sends one message per record with publisher confirms. `queue=` is the default exchange with the queue's name as the routing key (a `{field}` template too); `exchange=` + `routing_key=` (template or function) routes. Values and headers are built by `destinations/record_fields.py`, **the one owner of `headers=`/`value_field=`** that Kafka, API and S3 use too (IBM MQ: `value_field=` and the errors): a new message broker takes them from there. Nothing is ever declared on the broker.

- **aio-pika's plain connection, not `connect_robust`**: it reconnects behind the pool's back and cannot say which messages were confirmed. So `_usable` has a connection the broker dropped replaced (`connected`, not `is_closed`: that is only our own close), and a send that times out drops it.
- **A channel per send** (the broker closes the whole channel over one bad message, and names none), windows of `CONFIRM_WINDOW` (1000) publishes in record order. Only what was not confirmed is sent again (`delivered.still_to_send`).
- **Permanent** (`PermanentDestinationError`): a returned message (`mandatory`, on by default: RabbitMQ drops an unroutable one silently), no such exchange, no permission, over `max_message_size`. A nack (a full `reject-publish` queue), a lost connection and `timeout` seconds with **nothing** confirmed (a memory or disk alarm: the broker goes silent, it does not close) are retried.
- Header values are `str`, `int`, `float`, `bool`, None: aio-pika on Python 3.10 (9.x, `uv.lock` has both versions) cannot send bytes. There, a connection lost while messages are being written can show only by the timeout. The client cancels its own futures when heartbeats stop: await it through `_settled`, or that reads as the job being stopped.
- A routing function decides where a record goes, and nothing in `identity_config` can tell two functions apart: `BaseDestination.record_place(record)` gives the key it returned to the record's dedup hash (`content_dedup.with_place`). A destination steered by a function needs it.
- `reflowfy.testing` refuses the connection in replay mode (`testing/rabbitmq_layer.py`), as Kafka's. Log `rabbitmq_batch_sent` (debug); outcomes are the job's own. Map: `docs/features/rabbitmq-destination.toml`; tests `tests/unit/test_rabbitmq_destination.py`, E2E `tests/e2e/destinations/test_rabbitmq_destination.py` (`tests/e2e/rabbitmq.py`: a proxy that cuts or silences one test's connection), distributed `tests/e2e_distributed/test_rabbitmq.py`. E2E broker: `e2e-rabbitmq`, host port 5673.

### S3 destination: an object per job or per record

`destinations/s3.py` (`s3_destination`; optional boto3, so nothing imports it eagerly). `core/s3_settings.py` builds the client's arguments for the source and the destination.

- **Per job (default)**: one object per distinct filled `prefix`, `content_type` `json` (an array, what `s3_source` reads), `jsonl` or `csv`, named `<job id>-<hash of position and content>`: a job run again with the same content replaces its own object, and no other (the hash also holds what sets apart two groups of a record destination: `_settings`, all but how the client connects). The job id is not in `runtime_params` (a pipeline may have a parameter of that name): a destination that names what it writes reads `core/delivery.current_delivery()`, which the worker and `reflowfy test` set around the send (`delivering(job_id, position)`; the position is that of a parked job's slice, so its equal slices do not replace each other).
- **`per_record=True, key="users/{id}.json"`**: one object per record; of a job's records with one key only the last is written (warning `s3_key_repeated`).
- Every object is built before the first write, and a retry leaves out the ones written. boto3 runs in threads; the client is pooled by its settings, like Kafka's producer.
- Errors carry S3's code and the record's position, never the key (it can hold a record's value): boto3's own message quotes it. A redirect or a 4xx is permanent but for the codes in `_RETRYABLE_CODES`.
- The health check takes a 403 as healthy (debug `s3_bucket_probe_forbidden`): write-only credentials may not HeadBucket.
- A record rate limit paces the per-job form as a whole (`batch`), the per-record one in `slices`. Debug log `s3_objects_written`.
- Map: `docs/features/s3-destination.toml`; tests `tests/unit/test_s3_destination.py`, E2E `tests/e2e/destinations/test_s3_destination.py`, distributed `tests/e2e_distributed/test_s3_destination.py`; the last two on the stack's moto (`e2e-s3`).

### A destination per record: `@destination(per_record=True)`

`define_destination` runs once per job; `@destination(name=None, per_record=True,
on_error="fail"|"skip", concurrency=None, timeout=None)` turns a function `(record, runtime_params, **options) -> BaseDestination`
(sync or `async def`) into a `RecordDestination` subclass (`destinations/record.py`) that
`define_destination` returns (`return by_region`, or `by_region(env=...)`; kwargs become `options`). It is for
records of one job going to different topics/clusters/credentials. Options are bound
against the function's signature when the destination is built (`core/options.py`
`option_binder`, shared with `@transformation`), so a typo raises `TypeError` in
`define_destination` — it used to fail every record at route time, and with
`on_error="skip"` skipped them all while the job completed. `RecordDestinationFn` is
`Callable[Concatenate[Any, Any, ...], DestinationOrList | Awaitable[DestinationOrList]]`, so
pyright rejects a one-argument function or one returning `None`. A hand-written
`RecordDestination` subclass (no `_bind_options`) still takes any options.

- **Routing is a step of the job runner**, not of the send: `run_job_records_async` calls
  `RecordDestination.route()` right after `define_destination`, so every record has its
  destination before dedup and before the first send. It is reported as an `AppliedStep`
  named after the destination with `mode="route"` (`job_runner.ROUTE_MODE`), so its time and
  skips appear wherever a transformation's do (worker, `reflowfy test`).
- **Grouping:** destinations with the same class, `config`, `retry_config` and `dedup_identity`
  (`_group_key`, JSON) share one — 200 records over 3 topics open 3 producers. Records are
  mapped to their group by `id(record)` (the route keeps them alive). The key is everything
  the instance holds (`vars`), not only `config`: a function by its code, defaults and what it
  closes over, any other object by the state `copy` would rebuild it from (`_Parts`; a lock is any
  lock), and by identity when it keeps that to itself (an `SSLContext`, a client). Two tenants' `headers=` functions, or a custom
  destination's own attribute, used to be merged into the first record's. An attribute the group
  itself sets goes in `_SET_BY_THE_GROUP`.
- **Failures:** `SkipRecord` skips with its reason; `on_error="skip"` skips any other exception
  with `type(exc).__name__` as the reason (never the message: it can carry record values, and
  reasons are counted); `"fail"` (default) raises `RecordDestinationError` (a `PipelineError`)
  naming the destination, the record's position and the exception type. A return that is not a
  `BaseDestination` (or is another `RecordDestination`) always fails. `SkipJob` drops the job.
- **Shared connections (`destinations/pool.py` `ConnectionPool`).** One pool per
  `RecordDestination` (per job, carrying its request budget), which takes its connections from
  the event loop's pool when one is open (see "Connection pool per worker" below);
  `_group_index` sets `connection_pool` and `request_budget` on every group. Kafka takes its producer from the pool keyed by `_connection_key()` (all
  producer kwargs — cluster, credentials, compression, producer_config — **not** the topic; an
  `ssl_context` is keyed by identity), API its client keyed by scheme+host, client headers and
  timeout. `pool.get` creates each once under a per-key lock (groups send concurrently); the
  pool, not the destination, closes them (a destination's `close()` only releases them). Keyed by host on
  purpose: one client for the whole job measured ~20% slower than one per host (httpcore pool
  contention). The shared client's keep-alive pool is sized to the concurrency (httpx keeps 20
  by default and churned connections above it). `health_check` runs once per
  `BaseDestination.health_key()` (Kafka: per cluster, or per topic+group when it measures lag;
  API: per host + client settings; default `None`: every destination). Measured (200 records,
  5 ms latency, plain HTTP): a destination per record went from 1,685 ms / 200 clients / 200
  HEADs / 156 ms loop stall to 341 ms / 1 / 1 / 22 ms, the template pattern unchanged.
- **One request budget.** The record destination's `RequestBudget` (`request_budget`) holds an `asyncio.Semaphore` (created lazily, in the sending loop); a pooled per-record API destination
  acquires it per request, so `concurrency` caps requests across **all** groups together (it
  used to multiply: groups × each destination's own `concurrency`).
- **Advice.** A job of `ADVICE_MIN_RECORDS` (10)+ records that built one destination per record
  logs a warning once per record destination per process (`destination_per_record`): per-record
  values belong in templates (encoding, grouping).
- **Worker:** dedup hashes each record against **its own** destination
  (`destination_identity(d)` for each `d` in `destination.destinations_for(record)`), so one record to two topics is
  two writes; after dedup the destination is **not** re-resolved for a `RecordDestination`
  (each was built from its own record, and re-routing would count skips twice).
  `send_with_retry` sends the groups through `for_each_concurrently` (the record
  transformations' worker pool), each with its own retries, so a failing group does not
  re-send the ones already written; the first failure cancels the sends in flight.
  `health_check` (every group healthy) and `close` (all closed, first error raised after) run
  through the same pool.
- **Concurrency/timeout, as `@transformation(per_record=True)`:** `effective_concurrency()` (the
  decorator's `concurrency`, else `TRANSFORM_CONCURRENCY`, 16) is the request budget above, the
  groups in flight and, for an `async def` function, records routed at once
  (`AppliedStep.concurrency` reports the latter; `None` for a sync function, which routes
  sequentially in one thread). `concurrency=1` sends one request / one group at a time. `timeout` (async only — a sync function in a
  thread cannot be interrupted, so it raises `TypeError` at decoration) wraps each call in
  `asyncio.wait_for` and turns a timeout into `TimeoutError("timed out after Ns")`, which then
  follows `on_error` (reason/type `TimeoutError`).
- Observability: the existing skip path (`records_skipped`/`record_skip_reasons`,
  `reflowfy_records_skipped_total{transformation=<name>}`, the `… skipped N records` line);
  `records_routed` info log `<name> routed N records to K destinations`; a warning when every
  record was skipped; `destinations` (count) in the job's `stats`, present only for a record
  destination. No new metric: a topic or cluster as a label is unbounded.
- **Sending outside the worker.** `reflowfy test` sends and closes the destination in one
  loop (a Kafka producer belongs to its loop).
- **Several destinations per record.** The function may return a list (a multicast) or
  `fan_out(d1, d2, optional=[d2])`: the record joins each group. A group is optional only
  while every record that chose it said so; an optional group that fails (after its own
  retries) or is unhealthy is logged (`destination_optional_failed` /
  `destination_optional_unhealthy`) and appended to `failed_optional`, and the job completes.
  Dedup claims one hash per (record, destination); a record already in one destination is
  narrowed to the others with `keep_only`.
- Tests: `tests/unit/test_record_destination.py`, `test_destination_pool.py`,
  `test_record_templates.py`, `test_fan_out.py`; E2E
  `tests/e2e/destinations/test_record_destination.py` (`e2e_record_destination_test`, one job to
  topics `e2e-rd-eu`/`-us`/`-apac`, in route, skip and fail modes).

### Several destinations: a list or `fan_out`

`define_destination` may return a list, or `fan_out(d1, d2, optional=[d2])`
(`destinations/fan_out.py`): every record goes to each. `job_runner.run_job_records_async`
turns a list into a `fan_out` (`as_destination`); `FanOut` is a `RecordDestination` whose
function returns the same targets for every record, so routing, grouping, per-group retries,
pooling, health checks and per-(record, destination) dedup are the record destination's
(above). It is reported as a route step named `fan_out`. A required destination that fails fails
the job; an optional one is logged and counted — `destinations_failed_optional` in the job's
`stats`, present (like `destinations`) only for a record destination. No new metric: a
destination is not a low-cardinality label, and the job's own outcome is still `completed`.
Like any record destination it is **not** re-resolved after dedup drops records, so an
`api_destination` whose body carries the records belongs in `per_record=True` mode there.
`fan_out` and `PermanentDestinationError` are exported from `reflowfy` (also importable from
`reflowfy.destinations.fan_out` / `.base`). Tests: `tests/unit/test_fan_out.py`.

**A `@destination(per_record=True)` in the list** (since 2026-12-09): `[by_region,
pipeline_destination("x")]` or `fan_out(by_region(env=...), d2)` — bare or called. Each record
goes where it chooses *and* to the others, so a shared router stays generic and the pipeline that
needs more adds it beside it. `FanOut._targets_of` asks each inner router's own `_targets_of` (the
first half of `RecordDestination.route`: its sync/async call, `timeout`, `concurrency`,
`on_error`, its name in a failure) and merges the per-record targets; the fan-out keeps the groups,
pool and bookkeeping. A record an inner router skips is skipped by the **whole** fan-out (a skip
drops the record), reason `"<router name>: <reason>"`, counted once; a later router is asked only
about the records still live (`_targets_of(positions=, total=)`, so its errors still say `record N
of M` of the job). `optional=[router]` — the instance, or the bare class `fan_out` built — makes all
it chooses optional; the job's `effective_concurrency` is the lowest inner router's.
`fixed_targets()` is None then, so a per-record *function* returning such a fan-out fails
(`returned FanOut … which chooses destinations per record itself`). A fan-out inside a fan-out is
still refused. `define_destination` is typed `-> Destinations | Awaitable[Destinations]`
(`destinations/base.py`, exported): a list return used to fail pyright's override check.
Tests: `test_fan_out.py::TestPerRecordInside`; E2E
`tests/e2e/destinations/test_record_destination.py::test_a_list_with_the_per_record_destination_and_a_pipeline`
(`scenario="with_child"`); distributed `test_start_pipelines.py` `via="router_fan_out"`.

### Connection pool per worker

`destinations/pool.py`. Every Kafka/API destination takes its producer/client from the event
loop's `ConnectionPool` when one is open (`ConnectedDestination._shared_pool`, `destinations/connected.py`: its job's pool, else `loop_pool()`; that class opens, shares, replaces, probes and closes the connection of all five built-in destinations, which say only `_connection_key`, `_open`, `_close_connection` and `_probe`), keyed by `_connection_key()` — so jobs, executions and pipelines writing to the
same cluster with the same credentials share one producer, and the same host with the same
client settings one client; different credentials never share. Scopes: the worker opens one for
its life (`KafkaJobConsumer.start`) and closes it after draining; `LocalDispatcher` opens one per
execution loop and `close()` (end of the drive loop) closes it; `reflowfy test` uses `loop_pool_scope()` around one job's send. A producer belongs to its loop,
so a pool never outlives one (`WeakKeyDictionary` by loop). Outside any scope a destination has a pool of its own.

- `close()` on a destination **releases**, never closes, a pooled connection. A job still completes only after every ack (Kafka `send` awaits them all).
- Idle eviction: unheld connections unused for `DESTINATION_POOL_IDLE_SECONDS` (default 300) are
  closed on the next `get` and by a sweeper task. A destination that saw a connection fail
  (Kafka send/ack error, httpx `TransportError`) calls `evict` (an API destination once per
  job), so the retry builds a new one, and `forget_health`, so the next check probes again;
  an evicted connection still held is closed on its last release.
- Health: `pool.cached_health(health_key, probe)` reuses a healthy result 30 s; an unhealthy one
  is not cached; concurrent checks of a key share one probe.
- Observability: info `pool_connection_created` / `pool_connection_evicted` (reason `idle` or
  `error`) / `pool_closed`, debug `pool_connection_reused` (once per destination joining, not per
  request). Keys are logged as `kafka#<hash>` — a Kafka key holds the SASL password. No metric.
- Tests: `tests/unit/test_destination_loop_pool.py`.

### Job traces

`core/spans.py` + `observability/tracing.py` (off without `OTEL_EXPORTER_OTLP_ENDPOINT`). A job is a trace of its own: `process_job` (`open_root`, kind `job`) over `source.fetch`, `record_type.validate`, `transform <name>` (a declined step too, mode `skipped`), `route <name>`, `dedup`, `destination.health_check`, `destination.send` and, for a record destination, `send <Class>` per group. A new step of a job gets an `open_step` (a context manager, or closed in a `finally`); retries and records whose call raised are span events (`add_event`, 20 per span). Attributes go through `set_attributes` (`reflowfy.<key>`): counts, names, ids and error **types**, never a record value or an error message (`mark_failed` writes the type only; `SkipJob` and `RecordRateStopped` are stops, not failures). A destination names where it writes with `span_target()` (topic, host, target pipeline; never a credential). The manager's `plan` span (kind `plan`) is another trace: jobs **link** to it (`linked_span` of the message's `traceparent`), and a child run's plan links to the job that asked (`pipeline_starts.traceparent`).

- **Kept or dropped when the job ends**, not when it starts: `JobSpanBuffer` holds a job's spans and `TraceSettings.keeps` keeps failed jobs, slow ones and a sample by trace id (`REFLOWFY_TRACE_SAMPLE_RATIO`, unset: the standard `OTEL_TRACES_SAMPLER`/`_ARG`, which still decide for requests). `JobStats.decide_trace` asks right before the job row is written, so `stats.trace_id`/`trace_kept` say what was exported. `REFLOWFY_TRACE_STEPS=false` leaves the root span only.
- **The row has the steps too, traced or not** (`stats.timeline`, `core.spans.record_timeline` around the job): every `open_step` of the job writes `{step, start_ms, duration_ms, mode, records_in/out, failed}` (mode `skipped`: declined, it did not run); one opened inside another (each group's `send <Class>`) is part of it. `failed` is the step an error or `JOB_TIMEOUT_SECONDS` ended (one that never returned lasts until the job was given up), not a `SkipJob` or a cancelled run; it is `failed_step` on the `job_failed` line. At most `MAX_TIMELINE` (50) steps, the last one always kept. A parked job's is its last delivery's; the ClickHouse history has none. The destination's health check is a step (`destination.health_check`). The console's job panel reads it as spans where no trace was kept (`ui/src/lib/jobSteps.ts` `timelineSpans`). Map: `docs/features/job-timeline.toml`; tests `tests/unit/test_job_timeline.py`.
- The buffer always holds a job's steps (direct children of the root, which end last), then `REFLOWFY_TRACE_MAX_BUFFERED_SPANS` others and as many failed ones. A failed run's trace id stays in its `error_history` entry after a retry.
- Each service starts tracing after `setup_logging` (or its lines are lost) and flushes on stop (`shutdown_tracing`); `/health` and `/metrics` make no spans. Logs `tracing_enabled`, `tracing_flushed`, `tracing_setting_invalid`, `span_not_described`.
- The e2e stacks keep half (`0.5`, and in local mode jobs of 5 s or more) and the tests compare the rows with what the mock OTLP receiver got (`tests/e2e/received_traces.py`). Map: `docs/features/job-traces.toml`; tests `tests/unit/test_job_spans.py`, `test_tracing.py`, E2E `tests/e2e/test_job_traces.py`, distributed `tests/e2e_distributed/test_job_traces.py`.

### Execution modes

`EXECUTION_MODE` env var selects `local` (in-process via `LocalDispatcher`, used by the default docker-compose) or `distributed` (Kafka via `KafkaDispatcher`). Same pipeline code runs in both.

### Dropping a job

`raise SkipJob("why")` from `source.fetch`, a transformation, `define_transformations`
or `define_destination` to drop the current job: `run_job_records` catches it and
returns the same empty-slice tuple an empty fetch does, so every caller (worker,
`reflowfy test`) treats it as a no-op — no destination write, no
failure. It subclasses `PipelineError`, so `pipeline_step` passes it through
untouched; `transformation_runner` re-raises it instead of wrapping it in a
`TransformationError`. An empty reason is stored as "no reason given". The job records as `completed` with 0 records — there is no
separate `skipped` state. A job whose fetch simply returns nothing already behaved
this way. `define_source`/`define_jobs` run manager-side and are NOT covered.

Observability: the reason rides back on `runtime_params["skip_reason"]` (a reserved
key on `RuntimeParams`) rather than a 5th return value. The worker logs
`Job <id>: dropped by pipeline (<reason>)` inside the job's `log_context`
(execution_id/job_id/pipeline_name bound), stores `skip_reason` in the job's `stats`
JSON, and counts it as `reflowfy_jobs_processed_total{status="skipped"}` — so a drop
is not silently indistinguishable from an ordinary completed job. `reflowfy test`
logs the same reason.

**Skips before the drop are kept.** A drop still returns the steps that ran before it
(`run_job_records` → `([], [], applied, None)`; the runner hangs them on
`SkipJob.applied_steps`, and a per-record step cut short by a sibling record's `SkipJob`
contributes the `SkipRecord`s already finished via `SkipJob.step_skip_reasons`). So a
`SkipRecord` followed by a `SkipJob` logs `records_skipped` *then* `job_dropped`, and the
job's stats carry both `record_skip_reasons` and `skip_reason`. Until 2026-11 the drop
discarded the steps and only `job_dropped` appeared. Tests: `tests/unit/test_skip_job.py`.

### Elasticsearch window modes

`elastic_source(..., docs_per_job=N)` plans `ceil(count / N)` jobs (capped by `max_slices`) after one `search_after` pre-scan of the sort keys. `window_mode` decides what a job reads from:

- `"snapshot"` (default): every job reads one PIT opened at planning, so the run sees the index as it was at the start, in exact `docs_per_job` windows. The PIT is shared state: an Elasticsearch restart, or workers stopped longer than `pit_keep_alive` (30m), destroys it and every remaining job fails with `No search context found`.
- `"range"`: windows are value ranges `(a, b]` of the **first `sort` key** (which must be a real field — `_doc`, `_shard_doc`, `_score` or no sort raise), and each job opens its own 5-minute PIT, pages through its range and closes it. An ES restart fails only the jobs in flight — re-run them with `POST /executions/{id}/retry-failed`. Documents sharing a boundary value all fall in one window (sizes are approximate; an all-equal field degenerates to one big job), and documents indexed or deleted while the run progresses may or may not appear. Use it for long runs. **Planning range windows:** when the first sort key is numeric or a date (`HISTOGRAM_FIELD_TYPES`, checked with `_field_caps`), `_histogram_boundaries` cuts the edges from counts — min/max, one 50 000-bucket histogram, then up to `HISTOGRAM_REFINE_ROUNDS` (3) requests that split every bucket holding more than a window (a `range` agg with a histogram inside, all heavy buckets at once) — no PIT, a few requests whatever the count. A window that needs only part of a bucket is cut inside it in proportion (`_cut_buckets`, as if the bucket's documents were spread evenly; integers round to a whole value, edge `c - 1`), so jobs stay near `docs_per_job` when buckets are coarser than jobs; any edges partition the axis, so this moves sizes, never coverage. Refinement asks at most `HISTOGRAM_BUCKETS // 3` heavy buckets per request (several requests per round when needed), so the response stays under the bucket cap. A keyword field, no values, or a refused aggregation (e.g. a cluster's lower `search.max_buckets`) falls back to the old pre-scan (`_scan_boundaries`, one request per `size` docs). Info log `range_windows_planned` (`method` histogram|scan, `fallback_reason`, `windows`, `missing_docs`, `requests`, `duration_seconds`). **Documents without the sort field** match no range, so they used to be read by no job once a plan had two windows or more: planning counts them (`_count_missing`, `must_not exists`), sizes the windows on the rest and adds one job with `window["missing"] = True` (fetched with the same filter); more than 2 × `docs_per_job` of them logs the warning `range_missing_sort_field` (one job holds them all). A payload without the key still reads a plain range. Measured on 3M docs (local ES, 1 shard): scan 53 s (`size=10000`: 30 s), histogram 0.2–1.8 s; 30 000 jobs: scan 54 s, histogram 0.2–1.2 s at a median of `docs_per_job` (decimals with ties vary more). `tests/unit/test_elastic_range_windows.py` checks exactly-once reads on tied values with a fake ES; `tests/e2e/sources/test_elastic_source.py::TestElasticRangeWindows` does it on a real index, and `tests/e2e/sources/test_elastic_range_planning.py` checks which planner ran (the manager's shipped `range_windows_planned` log) for integer, keyword, skewed-date and decimal-descending sort keys; the distributed `test_range_windows_cut_from_counts_hold_exactly_docs_per_job` reads that log from `E2E_DIST_LOGS_ES_URL` (default `http://localhost:9201`).

**Whole answers, one point in time.** Every search, scroll page and count goes through `_search`/`_complete` (`sources/elastic.py`): `allow_partial_search_results=false`, and `_shards.failed` or `timed_out` raise a retryable `SourceError` ("Incomplete results: 1 of 5 shards failed"), since a dead shard otherwise answers 200 with the other shards' documents. Skipped shards are not failures. Snapshot windows are counted on the PIT they read (a first `_count` only decides whether a PIT is needed), and composite pages (`docs_per_job` on a composite) are planned and read on one PIT too, so `pit_keep_alive` applies to them. `_split_on_pit` closes the PIT when no job was given it; a shared one expires. Extra keyword arguments of `elastic_source`/`s3_source` go to the client (`CLIENT_SETTINGS`, kept by every slice); an unknown name raises `TypeError`. An `id_based_api_source` id is percent-encoded into the URL (not into `body`): never encode it yourself. Map: `docs/features/breaking-points.toml`; tests `tests/unit/test_sources_lose_nothing.py`, `tests/e2e/test_sources_lossless.py`, `tests/e2e_distributed/test_sources_lossless.py`.

**The plan's view holds for every job.** Slices carry a fixed `now` (`_with_fixed_now`, `range` clauses only; `elastic_now_in_query_string` warns about the rest): each job read its own `now`, and snapshot windows then lost and repeated documents. Range mode refuses at planning what a `range` query cannot split: arrays in the sort field (`_check_one_value_each`), a `search_after` of its own, integer types an edge does not fit. A count takes the query's `min_score` and `runtime_mappings` too (`_matching`, `_count`).

### Custom sources

**A built-in source that holds a client** subclasses `ConnectedSource`; a new key of a slice goes in its `_slice_settings`, one that only planning reads in `_plan_settings`, so that no slice inherits it (`_narrowed`).

**Templates.** A source reads its settings from the resolved config, connection settings included: `connection_settings(config)` names the ones its client is built from, and `filled(resolved)` returns a copy with a client of its own when a template changed them (`disconnect()`). Read `self.config` only for what is passed on to slices. `to_json_safe` gives bytes as base64 text.

A `BaseSource` subclass in the user's project runs on workers like a built-in one: every
concrete subclass registers itself in `SourceFactory` under its class name when the class is
defined (`BaseSource.__init_subclass__`; abstract ones are skipped), and discovery imports the
module on every service. A source needs `fetch` and `health_check`, and usually `split`
(default: one job). `fetch` may return a list, a tuple, `None` (an empty slice) or any
iterable — a generator that `yield`s rows works — and `materialize_fetch`
(`sources/base.py`) consumes it into a list in the worker thread
(`job_runner.fetch_records`); anything else (a dict, a str, a coroutine) raises
`SourceContractError` (a `TypeError`, so `job_retry` never retries it). It used to go
through `to_json_safe`, which `str()`-ed it: a generator or an `async def fetch` sent the
characters of its repr, one per record, and the job succeeded. An async source subclasses
`AsyncSource` and implements `async def fetch_async` (awaited on the job's loop; its sync
`fetch` runs it via `run_coroutine_sync`, for callers that are not async); `split` stays
sync. `reflowfy.testing`'s cassette wraps both `fetch` and `fetch_async`, materializes
before storing what the job's own source returned, and keeps its re-entrancy flags in
`ContextVar`s (an async fetch awaits while other tasks run on the thread). The legacy `split_jobs` (manager-side fetch) was removed; a user
source that still defines it keeps working, but it is never called. The worker rebuilds each job's slice with the classmethod
`from_config(config)`: `cls(**config)` by default, `cls(config)` when `__init__` keeps
`BaseSource`'s `(self, config)` signature, or an override. `SourceFactory.serialize` proves
that contract at planning, once per `(type, config keys)` shape per process
(`check_round_trip`): JSON-encodable config, type registered to this very class, rebuild
succeeds and gives the same config — otherwise `SourceRoundTripError` naming the fix, instead
of every job failing on the worker. Two classes with one name log `source_type_replaced`; a constructor argument missing from `config`, which every worker would leave at its default, logs `source_config_incomplete`.
Tests: `tests/unit/test_custom_sources.py`; E2E `tests/e2e/test_custom_source.py`
(`e2e_custom_source`).

### Sources read inside transformations (`sources/step_fetch.py`)

A pipeline's own code may read any source: `source.fetch(runtime_params)` in a `def` step or
hook, `await source.fetch_async(runtime_params)` in an `async def`. `BaseSource.fetch_async` runs
`fetch` in a thread pool of its own (32; asyncio's default has cpu+4); `AsyncSource` implements it.
`fetch` in an `async def` still works, blocks the loop and warns once per class
(`fetch_blocks_event_loop`). `runtime_params` is typed `Any` there so a params TypedDict fits.

- `BaseSource.__init_subclass__` wraps each class's own `fetch`/`fetch_async`
  (`wrap_source_class`). The wrapper steps aside for the job's main source (`main_source`, set by
  `job_runner.fetch_records`, which retries it itself) and for `super().fetch()` on the same
  instance; otherwise it applies the source's `retry=` (used to be ignored on a direct fetch).
- **Per-job scope** `job_fetches()` around `run_job_records_async`: connections shared by
  address + credentials + settings (`shared_client`, closed at the job's end; in-memory
  SQLite/DuckDB excepted; a source object a second job reads too, e.g. built at module level, keeps
  its own connection between jobs), and counts. Outside a job a source keeps its own client.
- **`define_transformations` is called before every step**, so a fetch made there is remembered
  for the job (`remembering()`; key = class, everything the instance holds, all params and `limit`,
  pickled: what cannot be pickled is just read again; failures and empty results not kept (a hook may poll); 1 MB in all, more logs
  `hook_fetch_not_kept`). A fetch in a step is never kept.
- The worker's own calls of `define_destination` (a resumed parked job, after dedup dropped
  records) run in a `job_fetches()` of their own; the counts add up (`add_fetches`).
- A job transformed per slice (`JobSlices`) opens one `job_fetches()` per delivery and marks its
  records and params again after reading them from the job row, which does not keep the marks.
  `per_record_steps` asks `define_transformations` once per slice, each inside `asking(known)`: a
  fetch an earlier question made is reused, empty and large ones too, but only the first time a
  question asks for it (a hook may poll until there are rows).
- A source whose `fetch` reads another source leaves the pool (`_in_pool`), or 32 of them would
  wait for each other forever.
- Elasticsearch: such a lookup is one plain search; only a full page falls back to a scroll.
  `id_based_api_source(ids=[])` means no ids (it used to take the pushed ones); `None` takes them.
- Observability: `source_fetches: {class: {calls, records, seconds}}` in the job's `stats` and the
  `source_fetches` log line (only when there were any), `reflowfy_source_fetches_total{pipeline, source}`.
- **`load_query` imported from `reflowfy`** searches the first `queries/` folder that has the file:
  above the calling file, `./queries`, `./src/queries` (it looked in `./queries` only, so it found
  nothing in a scaffolded project).

**Record values are data, not templates (`core/literal.py`).** Every string of a source's config is
a Jinja2 template, so a pushed `{{ 6*7 }}` put into a query was sent as `42`, and any code in it ran.
Now strings holding `{{`/`{%` in params (`literal_params`, in `AbstractPipeline.resolve` and again on
the worker; a value equal to the parameter's default is the author's text and still renders), pushed
records, the rows a source fetched (dicts, lists, strings: not objects), what `split()`
read while planning (cursors, range edges, S3 keys) and the end-of-run hooks' params are marked `LiteralStr`, which `ParameterResolver` passes through, and
what a template renders to is marked too. The mark is on the string: `f"{value}*"` loses it, so
`literal(f"{value}*")`. The fields are plain `str` again for the send (`unmark_records`). Templates render in a `SandboxedEnvironment`. On the wire a marked string is
`{"$literal": …}`, as is a data dict shaped like `{"$secret": …}`: a pushed one used to be replaced
by the worker's environment variable of that name. Map: `docs/features/step-fetch.toml`; tests
`tests/unit/test_step_fetch.py`, `test_literal_values.py`, `tests/cli/test_queries_in_transformations.py`,
E2E `tests/e2e/test_step_fetch.py`, distributed `tests/e2e_distributed/test_step_fetch.py`.

### SQL source: bound values, `| ident`

`sql_source` query templates are rendered by `render_sql_template` (`sources/sql.py`), not the
generic resolver: every `{{ expr }}` **value is a bind parameter** (`:reflowfy_p0`…), never
spliced into the SQL. Values are written unquoted (`d >= {{ day }}::timestamp`; a space keeps
the `::` cast parseable); a quoted `'{{ x }}'` raises like any value in a literal (the old
quoted form was removed, 2026-11); a list/tuple is an
expanding bind (`id IN {{ ids }}` or `IN ({{ ids }})`); a value in a comment is dropped; a
missing parameter fails. **Identifiers need `{{ name | ident }}`** (validated
`[A-Za-z_][A-Za-z0-9_.]*`): a plain `{{ }}` after `FROM`/`JOIN`/`INTO`/`UPDATE`/`TABLE`/`BY`/`AS`,
next to a `.`, inside `"…"` or inside a longer `'…'` literal raises `SqlTemplateError`
pointing at `| ident` — this was a behaviour change (it used to be string substitution, i.e.
injection). `params={...}` binds hand-written `:name`s (in a `'…'` literal too, `interval ':n days'`; any other colon there is text); `id_column` is validated as an
identifier. `split()` wraps the rendered SQL (`WHERE id >= :reflowfy_lo AND id < :reflowfy_hi`)
and each slice carries the SQL and every value in `config["params"]` with `template=False`, so
the worker runs the same statement without the runtime params. One trailing `;` is dropped
before any wrapping (and the wrappers put `)` on a new line, so a trailing `--` comment is
harmless); `fetch(limit=n)` is `fetchmany(n)`. Unless `connect_args` or the URL sets them, PostgreSQL drivers get `connect_timeout` 10 s and TCP keepalives, MySQL ones the connect timeout (`_connect_args`). `split()` disposes its engine when planning ends (not a database in memory). `id_column` values are floored and text ids refused. Tests: `tests/unit/sources/test_sql_binds.py`.

### Secrets and API auth

- **`secret("ENV")`** (`core/secrets.py`; export it from `reflowfy` in the exports PR) is a
  `str` subclass holding the variable's value but remembering its name. `SourceFactory.serialize`
  writes `{"$secret": "ENV"}`, `SourceFactory.create` reads the variable from the worker's own
  environment (`SecretError` naming it if unset; no default, since a default would not travel).
  The manager plans with it too (`split()` connects), so set it on both. A source config that
  holds a *literal* credential when serialized logs `literal_secret_serialized` once per
  pipeline/type/field.
- **The user's own variables** live in `.env.pipelines` (read by the CLI, where `.env` wins, and by compose's manager and api). On a cluster they come from a Secret named by `deploy --env-from-secret` (`PIPELINE_ENV_SECRET`, chart `extraEnvFrom`). `deploy` and `run` name the ones they do not pass on, never a value. Values are taken as written, `$` and quotes included: the scaffolded compose file reads the file with `format: raw` (Docker Compose 2.30), `kubectl create secret --from-env-file` does too, and the CLI does when that compose file says so (`deploy_values.load_pipelines_env`); a project without it keeps python-dotenv's reading, and `run` names the variables whose `$` Compose expands.
- **Redaction.** `BaseSource.secret_fields` names a source's credential keys (Sql:
  `connection_url` — only the URL's password; Elastic: `auth`; S3: `aws_secret_access_key`;
  API: `auth_token`, `headers`). `public_row(row)` (`reflow_manager/redaction.py`: `redact_row(row.to_dict())`) is how every route returns a stored row — `test_routes_return_stored_rows_only_through_public_row` fails on a bare `to_dict()` — and also masks URL passwords in `error_message`/`hook_error`. It hides `job_payload`/`runtime_params` in every
  manager route returning job, execution, schedule or DLQ rows: declared fields, any
  credential-named key at any depth (`password`, `token`, `api_key`, `Authorization`,
  `secret`…) and the password of any `scheme://user:pass@host`. The stored rows are unchanged.
- **`REFLOWFY_API_TOKEN`** (`core/api_auth.py`): set (non-blank) on the API and the manager,
  every route but `/health` and `/metrics` needs `Authorization: Bearer <token>` (CORS
  preflight passes; the token is read per request). The API's `RunClient` sends it
  to the manager. Rejections log `auth_rejected` with `missing`/`invalid`, never the token.
  Helm: `auth.apiToken` or `auth.existingSecret` (api + reflow-manager only); compose:
  `${REFLOWFY_API_TOKEN:-}`. `/docs` is guarded too.
- Tests: `tests/unit/test_secrets.py`, `tests/unit/test_api_auth_and_redaction.py`.

- **Errors quote data.** Engines use `hide_parameters=True`, and any text of an error that leaves the process (log, route, job row) goes through `mask_error_text`. Request spans hide what the access log does (`tracing.hide_query_values`).

### Dispatch loop, leases and redelivery

Phase 1 (planning): jobs are streamed into Postgres in groups of `CHECKPOINT_BATCH_SIZE`, written earlier once their payloads reach `PLAN_FLUSH_BYTES` (4 MiB; one INSERT costs Postgres about three times its size in memory, so 1000 jobs carrying 200 records of 2 KB took 1.2 GB on one connection: `docs/perf/postgres-memory.md`; `plan_bytes` in the `plan_complete` log), each tagged with a `batch_number` that `/executions/{id}/stats` reports as "checkpoints" (a deduplicated job counts as done). **Batches no longer gate dispatch.** Phase 2 (`PipelineRunner._drive_execution`) is one continuous loop per execution:

- keeps up to `MAX_IN_FLIGHT_JOBS` (env, default 1000) jobs `dispatched`/`running`, topping the window up as jobs finish; per job: rate-limit token → send; the jobs sent are marked `dispatched` in groups (`mark_jobs_dispatched`, one commit each: after `DISPATCH_MARK_JOBS` = 100 sends, at the first send after `DISPATCH_MARK_SECONDS` = 1 s, and always before the send call returns — even when it raised), so only what was sent is marked and a send that fails mid-chunk leaves the rest `pending` to retry (it used to strand them as `dispatched`). A job sent but not yet marked stays `pending` until the next mark (with a low rate limit, until the next send or the end of the call); a manager dying then re-sends it, which the worker's claim makes harmless. It was one commit per job (three round trips), most of the manager's statements on a large run. Each message gets `metadata.total_batches` at send time (`_with_total_batches`; the count is read once per execution, `JobManager.count_batches`): it used to be written into every saved job after planning (`jsonb_set` over the whole plan, a second write of every pushed record);
- checks the execution state about once a second: `paused` stops sending (in-flight jobs finish), and `POST /executions/{id}/resume` starts a new loop. One loop per execution, by a lease on the execution row (`executions.driver_id` / `driver_heartbeat_at`): the owner heartbeats about once a second, others stand by and take over once it is older than `DRIVER_LEASE_SECONDS` (default 60) — the drive loop claims only while the execution is `running` (conditions given to `claim_driver`;  a loop standing by used to take a cancelled run's stale lease and only then see the cancel) — and a loop that finds itself replaced stops. At startup a manager frees leases left by an earlier process on its own hostname (a container restart), so recovery is immediate there; a replacement pod with a new name waits out the lease. Not a Postgres advisory lock: a force-killed pod's session lock lingers on its zombie connection until TCP keepalive (hours) and blocked every resume;
- has **no batch timeout**: slow or stopped workers never fail the execution; it warns every 10 min with no progress instead;
- retries database errors with backoff (5 s doubling to 60 s) instead of exiting — the job rows are the state, so a Postgres restart just pauses dispatch. What counts as one is `TRANSIENT_DB_ERRORS` (`store/db_errors.py`: `DBAPIError`, a full pool's `TimeoutError`, `PendingRollbackError`), shared by every place that decides it; an error in the middle of sending rolls the session back and leaves the sent jobs `pending` (`sent_jobs_unmarked`; the worker's claim makes the second message harmless);
- runs in one event loop, so the Kafka producer is created once per execution.

**The execution row is read for its state, not its params.** `executions.runtime_params` is a deferred column (`store/models.py`), and the planner and drive loop check the state about once a second. They used to load the row for it (`get_execution`), when it held a PushPipeline's whole pushed list (40 MB for 200k records), so Postgres served and the manager JSON-decoded the whole push each time (dozens of times per run; at 200k records the planner and loop spent most of their time on it). Now `ExecutionManager.get_state` reads one column, `store_job_counts`/`set_total_jobs` are single UPDATEs, and `runtime_params` loads only where it is read (recovery, lifecycle hooks, the routes). **A push run's records are not stored on the execution** (`execution.split_pushed_records`, in `create_execution`): the jobs carry them and the planner gets them in memory from whoever started the run. The row keeps `records_count`, which every route shows as `runtime_params.records = {"count": n}` (`Execution.public_params`), and the list itself in the deferred `pushed_records` column only when the pipeline defines an end-of-run hook (`pipeline.has_end_hook()`), whose `params["records"]` it fills. Rows from before keep their records in `runtime_params` and are shown as stored. A resumed run uses the rate its plan persisted, None = unlimited, without calling `define_rate_limit` again (only a run planned before the rate was persisted, neither `mode` nor `records_count` set, resolves it again), and keeps the mode it was planned for (`executions.mode`, not the manager's). A resume that raises ends the run `failed`, unless another loop holds its lease (`start.fail_unless_driven`) or the database failed (left for the next recovery). In local mode the jobs of a dead loop are requeued by the loop that now holds the lease, never by `/resume` (the job in hand ran twice), and the lease is renewed while a local job runs (`lease_keeper.LeaseKeeper`). Planning CPU: `literal_secret_fields` skips the redact-and-compare for a field with no credential-named key and no `://` string below it (it ran over every record of every job), and `encode_secret_refs`/`to_json_safe` pass plain scalars without a call each. `scripts/bench_large_push.py` measures a run against a real Postgres (statements, `runtime_params` loads, TOAST MB read, WAL); results in `docs/perf/large-push-run.md`. Tests: `tests/unit/test_large_run_db_load.py`; E2E `tests/e2e/test_large_push.py`; distributed `test_push_pipelines.py::TestPlanning::test_a_large_push_arrives_once_and_every_job_knows_the_batch_count`.

**A source with no data (`executions.no_data`).** A plan with no jobs (ES count 0, a SQL query with no rows (with or without `id_column`), no S3 key, `define_jobs` yielding nothing or only `job([])`) no longer starts a dispatch loop: after `plan_complete` the planner calls `_finish_empty_plan`, one CAS `UPDATE` to `completed` with `no_data = true` (a cancel that landed first wins; a run paused before planning stays `paused` and its `/resume` loop finishes it the same way). If that write hits a database error (`empty_plan_settle_deferred`) the planner falls through to the drive loop, which retries database errors and settles 0 jobs as `no_data` too. `no_data` is written on every terminal transition and cleared by `reopen_execution`, so after `/retry-failed` it describes the latest end. The drive loop's `_finalize_execution_state` also sets `no_data` when the run completes and no job fetched a record (`JobManager.any_records_fetched`: one EXISTS on `stats.records_input`; a job with no stats, or dropped by `SkipJob` — `skip_reason` stored — counts as having data; an error there settles it as an ordinary success, `no_data_check_error`). Before, an empty run ended `completed` and looked exactly like a success. Observability: `execution_no_data` (no jobs) / `execution_no_records` (empty jobs) info logs, `execution_finished` with `no_data`, `reflowfy_executions_no_data_total{pipeline, reason="no_jobs"|"no_records"}` (a new counter: no existing one records execution outcomes), `no_data` in `/executions/{id}/stats`, the API's `/executions/{id}/status`, `Execution.to_dict` and `ExecutionSummary` (so `on_execution_complete` can branch). `reflowfy test` prints `⚠️ Source returned no data…` instead of `Test complete`, logs `preview_no_data` and adds `no_data` to `--json`. Map: `docs/features/no-data-execution.toml`; tests `tests/unit/test_pipeline_runner_drive.py` (empty plan, races, finalize), E2E `tests/e2e/test_no_data.py` (`e2e_no_data`), distributed `tests/e2e_distributed/test_no_data.py` (`dist_no_data`).

**Planning crashes.** Phase 1 holds a heartbeated lease on the execution (a thread refreshes `driver_heartbeat_at` every 10 s while planning blocks, e.g. enumerating 2M ES docs) and sets `executions.plan_complete` only after the last job is saved. A manager killed mid-plan leaves `plan_complete = false`, which used to look like "no unfinished jobs" and ended `completed` having processed nothing (or dispatched a fragment of the plan). Recovery (`PipelineRunner._recover_plan`, also for `pending` executions) waits while the planning lease is fresh — a rollout's old pod may still be planning — and once the lease is gone and the execution is older than `DRIVER_LEASE_SECONDS` it marks the execution `failed` with "The manager stopped while planning this execution… run it again". A plan cannot be continued (the source's position is not saved), so the fix is a new run. `plan_complete` is `NOT NULL DEFAULT FALSE`. The supervisor (`supervisor.py`, every 30 s, in both modes) does the same without a restart for a run whose planning lease is stale in two sweeps in a row (`plan_abandoned`); a `pending` run that no planner has claimed is left to startup recovery. Planning holds no pooled connection while the source or a pipeline hook runs (`_release_connection` before each step of the plan): idle transactions of slow plans used up the pool.

**A run that raises.** `start.fail_run` writes `failed`, retrying database errors until it is saved (`execution_mark_failed_retry`), and settles the jobs first: those of a finished plan that no worker started become `failed` with the run's error (`jobs_failed_with_run`), so `/retry-failed` runs exactly them; those of an unfinished plan are `cancelled`.

**Dead database sessions.** Every Reflowfy connection asks the server to probe it with TCP keepalives (`store/db_settings.py`: idle 30 s, 10 s × 3 probes, so a killed process's session is dropped in about a minute instead of the two-hour default). Without it a force-killed manager's `idle in transaction` session kept its locks, and the replacement's startup `ALTER TABLE … ADD COLUMN IF NOT EXISTS` queued behind it and never finished. Migrations now skip columns that exist (no lock taken) and give up after `lock_timeout` 5 s on the rest. `DB_SESSION_KEEPALIVES=false` turns the settings off (PgBouncer rejects startup options). **One DATABASE_URL, two drivers**: the options after its `?` have libpq's names, which psycopg2 takes and asyncpg refuses as arguments, so an asyncpg engine is always made from `async_engine_settings(url)` (`sslmode`… go to asyncpg as a DSN, `connect_timeout` as `timeout`, `sslrootcert=system` as an SSL context, asyncpg's own names as they are, what it has no match for is left out and logged once, `database_options_ignored`); the e2e stacks' own addresses carry such options.

Job states: `pending → dispatched → running → completed | failed | deduplicated` (or `running → pending` again when `job_retry` schedules a retry, see below). The **worker claims** a job before running it (`WorkerExecutor._claim_job`: `pending|dispatched → running`, `attempts + 1`). Any other delivery of that job — Kafka redelivery after a rebalance/scale-down/crash, or a lease re-send — sees it `running`/finished and is skipped, committed, logged and counted as `reflowfy_jobs_processed_total{status="redelivered"}`. A job with no row runs anyway. While PostgreSQL is unreachable the claim, and later the outcome's write, wait for it (`JobStore._retry_db_operation`, log `worker_db_wait`): the job used to run unclaimed, its outcome was refused and it was sent again an hour later. A worker asked to stop waits at most 10 s more; a job it could not claim is not run and its message not committed (`ClaimAbandoned`, log `job_claim_abandoned`). Any other database error at the claim still fails open.

**What decides on a run and its jobs together locks the execution row first** (`JobManager.lock_execution`): `/retry-failed` (`ReflowManager.retry_failed`: requeue and reopen, one commit) and the loop's settling of the run. `cancel_unstarted_jobs(only_if_ended=True)` takes no lock (see "Stopping an execution"): each of its statements stops once the run is open again. A value PostgreSQL refuses (`PERMANENT_DB_ERRORS`, a `DataError`) is never waited out: it ends the run, or is a 422 at `/run`. A dedup claim is released only by the delivery that still holds the job (`release_record_hashes(claim_token=)`). Map: `docs/features/service-faults.toml`.

**Text Postgres refuses.** A NUL or a lone surrogate in a job's `stats` or an error message made the row unwritable, or unreadable by every later `->`. `stats` go through `store/storable.py` `storable`, error columns are `StorableText` (a NUL is dropped, a lone surrogate becomes `?`); write any new column of user text the same way.

**The claim fences the worker's writes.** It also writes a fresh token to `jobs.claimed_by` (kept on `JobStats.claim_token`), and the heartbeat, the final outcome and a `job_retry` write all require `state = 'running' AND claimed_by = <token>` (`WorkerExecutor._owned`); right before the send the worker checks it still owns the job (`_still_owns`, fails open). They used to match `job_id` alone, so a worker that stalled past its lease (GC pause, partition) overwrote a job that the sweep had requeued and another worker claimed, failed out of attempts, or that was cancelled after the requeue — and its heartbeat kept the new owner's lease alive. A delivery that lost its job sends nothing more, writes nothing, logs `job_claim_lost` and counts as `reflowfy_jobs_processed_total{status="superseded"}` (not `jobs_failed_total`); its stats are not stored (the row is the owner's). Dedup claims are not released then: they are keyed by `job_id`, which the owner shares. Tests: `tests/unit/test_state_transitions.py`.

**Execution transitions are compare-and-set.** `ExecutionManager.update_execution_state` writes `UPDATE … WHERE state IN ExecutionState.FROM[to]` and returns None (log `execution_transition_refused`, no terminal listener) when it loses; nothing leaves a terminal state except `reopen_execution` (terminal → `running`, also CAS). The planner moves `pending → running` only (`from_states=`), and the drive loop settles the execution only while no job is pending/dispatched/running (`unless_jobs_unfinished`). These used to read, then write unconditionally: a `/cancel` that landed while the execution was still `pending` was overwritten by the planner and the run went ahead in full (with the cancel hook already fired), a pause racing the end turned `completed` into `paused`, the loop's final state could overwrite a cancel, and `/retry-failed` racing the loop's end left it `running` with no loop. Map of every state machine and what is still open: `docs/state-machines.md`.

**Pipeline code cannot take the worker with it.** Run it through `core/async_utils` (`call_hook`, `run_in_thread`, `await_user_code`), never `asyncio.to_thread`: a `StopIteration` leaving a thread is never delivered on Python 3.11/3.12 (the job hung for ever), and `sys.exit()` or a `CancelledError` of the code's own ended the worker, then the next one to take the job. Each becomes a `UserCodeError` (a `RuntimeError`), an ordinary failure counted under the original's type; `WorkerExecutor._run_job` runs the job in a task of its own, so only a cancel of the worker's task is a stop, and the second SIGTERM raises `ForcedExit`. `storable` (`store/storable.py`) takes NUL characters and lone surrogates out of errors and stats (PostgreSQL refused the write of the failure itself). Dedup hashing and the parked plan's JSON run in threads, item by item (`encode_json`; the engine reads a JSON column over 4 MB as text for `decode_json`).

**`JOB_TIMEOUT_SECONDS`** (worker; 0 = off, the default; chart `worker.jobTimeoutSeconds`; `worker/job_timeout.py`). A job past it is cancelled and fails with `JobTimeoutError` (a `TimeoutError`: `job_retry` decides as usual), its message committed. Waiting for record-rate tokens or for PostgreSQL does not count (`not_counted`). An `async` step ends there and the worker goes on; a thread cannot be stopped, so if one (the loop's, or a `fetch_async` one) is still busy 5 s later the process leaves the group and exits 1, to be restarted. Logs `job_timed_out` (with the lines the threads are at) and `worker_stuck_exit`. Off, a fetch that never returns still holds its worker for ever. Map: `docs/features/breaking-points.toml`.

On SIGTERM the worker **drains**: it stops taking messages, lets the job in progress finish and commit, then leaves the consumer group (`KafkaJobConsumer.request_stop`, which wakes a loop that waits out a connection backoff; a second signal exits at once). A job longer than the pod's `terminationGracePeriodSeconds` (120 s in the chart) is still killed mid-way and re-run once its heartbeat lease expires, re-sending what it had already written.

**Leases** (swept by the drive loop every `JOB_LEASE_SWEEP_SECONDS`, default 60): a worker refreshes a running job's `updated_at` every `JOB_HEARTBEAT_SECONDS` (default 30), so `running` with no heartbeat for `JOB_RUNNING_LEASE_SECONDS` (default 300) → back to `pending`, or `failed` after `JOB_MAX_ATTEMPTS` (default 3) claims, counted as `status="lease_expired"`; `dispatched` but never claimed after `JOB_DISPATCH_LEASE_SECONDS` (default 3600) → re-sent. A long job is never mistaken for a dead one; a killed worker is noticed after about 5 minutes. The chart gives workers `terminationGracePeriodSeconds: 120` to finish the job in hand on SIGTERM. A worker killed without leaving the consumer group holds its partitions until the broker's session timeout (`KAFKA_SESSION_TIMEOUT_MS`, default 10 000; `KAFKA_HEARTBEAT_INTERVAL_MS` 3000), then they move to the other workers; the distributed test stack sets 6 s and short leases (`scripts/e2e-distributed.override.yml`). In local mode the loop runs the jobs itself: a `LeaseKeeper` thread renews its driver lease during a long job, and jobs left by an earlier loop are requeued only once this loop holds the lease (before, `/pause` then `/resume` during a job stalled the run for an hour and sent it twice).

**Stopping an execution.** `POST /executions/{id}/cancel` moves a pending, running or paused execution to `cancelled` (terminal), marks every job no worker has started — `pending` or `dispatched` — `cancelled`, and the dispatch loop and the planner stop within about a second (a blocking source call, e.g. the enumeration before the first slice, finishes first). Messages already in Kafka are skipped: the worker's claim (`pending|dispatched → running`) fails for a cancelled job, so it is committed and counted as `reflowfy_jobs_processed_total{status="cancelled"}`. Jobs already `running` cannot be interrupted and finish, so a little more may be delivered after the call returns. Stats show `jobs_cancelled`. Every `failed` end cancels the unstarted jobs too (`end_execution`), and planning cancels those it saved after the last check; `CANCEL_BATCH_SIZE` (5000) jobs per commit, each batch with its own time. **The execution row is never locked while jobs are cancelled** (each statement checks the run's state itself): a worker writes its job, then the execution's counts, so the other order deadlocks. A finished execution answers 409.

`PATCH /executions/{id}/state` is an administrative override and accepts only `failed` (force-fail a stuck run, with `error_message`) and `cancelled`, from a non-terminal state. Every other state has an owner and answers 422 with a pointer to it: `completed` is set by the system once all jobs finished, `paused`/`running` by `/pause` and `/resume` (which also restart the loop), a retry by `/retry-failed`. It used to set any string and any transition, e.g. `running → completed` while a loop was dispatching, or `completed → running` with nothing driving it.

**Pause during planning** cannot stop the planner half way — its position in the source lives in the manager's memory — so it means: planning finishes, nothing is dispatched until `/resume`. That holds for a pause before planning starts too: the planner's `pending → running` loses, it plans anyway and the execution stays `paused`; a cancel or force-fail before then ends planning before it begins (`plan_aborted`).

**Automatic retries (`job_retry`, opt-in).** A pipeline with `job_retry = JobRetryConfig(max_retries=2, backoff_seconds=30, multiplier=2, max_backoff_seconds=600, retry_on=..., never_retry=...)` (`core/job_retry.py`; also an `__init__` kwarg) has its failed jobs retried; `None` (default) changes nothing. The manager puts `config.to_dict()` (exception classes as import paths) in every job's `metadata["job_retry"]` and **the worker decides** (`WorkerExecutor._finish_failed_job`): the error — or anything in its `__cause__`/`original_error` chain — matches `retry_on` and not `never_retry` (which wins), and fewer than `max_retries` retries were scheduled (counted in the job's previous `stats`) → the job goes back to `pending` with `jobs.next_attempt_at = now + backoff` (exponential, capped; an error's `retry_after` is honoured up to the cap), `attempts` reset to 0, the error kept; otherwise `failed` as before. Defaults: `retry_on` = `SourceError`, `DestinationError`, `TimeoutError`, `ConnectionError`, `socket.gaierror`, `httpx.TransportError`; `never_retry` = `RecordValidationError`, `StepOutputError`, `PermanentDestinationError`, `KeyError`, `TypeError`, `ValueError` (so `TemplateError`) — bad data and bugs fail the same way every time. A failed health check is a `DestinationUnhealthy` (a `DestinationError`). A retry is not scheduled once the execution is cancelled/failed (the update is guarded on the execution's state). The drive loop only fetches pending jobs whose `next_attempt_at` has passed, and the execution cannot end while one waits (it is still `pending`); `mark_job_dispatched(sent_after=…)` leaves a retry scheduled after the send pending, and the worker's claim refuses a pending job whose backoff has not passed (an old message delivered again). Content-dedup claims are released on every failure, so the retry re-claims its records; a retried job runs from the start and re-sends what it had written unless `enable_duplicate_records = False`. Retries live on the manager/worker path (local and distributed); `reflowfy test` runs a job once. A retried job's hooks see `runtime_params["retry_count"]` = the retries used and `is_retry` True (`WorkerExecutor._set_retry_params`, from what the claim returned; the manager plans every job as a first attempt). Observability: `Job failed (X), retry 1/2 in 30s` (`job_retry_scheduled`) / `… not retried: …` (`job_retry_exhausted`), `retry_count` + `error_history` (type + 200-char message, last 5) and `retry_scheduled`/`retry_in_seconds` in the job's `stats` (only for a `job_retry` pipeline; a job that succeeds after retries keeps `retry_count`/`error_history`, so it does not look like a first-time success), `reflowfy_jobs_processed_total{status="retry_scheduled"}` (and not `jobs_failed_total` until the final failure), `jobs_retry_scheduled` in `/executions/{id}/stats`. Tests: `tests/unit/test_job_retry.py`, `test_job_retry_worker.py`.

**`job_retry` vs `JOB_MAX_ATTEMPTS`.** Two different things, side by side: `JOB_MAX_ATTEMPTS` caps how often a job whose **worker disappeared** (no heartbeat, never reported) is re-run by the lease sweep; `job_retry.max_retries` caps how often a job that **failed with an error** is re-run. Each scheduled retry resets `attempts`, so it gets the full lease budget again.

**Step retries (`RetryConfig`, `core/retry.py`).** The third retry, inside the job and right away: one `RetryConfig(max_attempts=3, min_wait_seconds=1, max_wait_seconds=60, multiplier=2, retry_on=None, never_retry=None)` for all three steps — `elastic_source(..., retry=)` (also `sql_source`/`s3_source`/`id_based_api_source`, `source.with_retry(cfg)` on any source, or a `retry` class attribute on a custom one), `@transformation(..., retry=)` (or a `retry` class attribute on a `BaseTransformation` subclass, checked by `TransformationMeta`), and the destinations' existing `retry_config=` (default stays 3 attempts; it moved off tenacity onto the shared engine, `destinations.base.RetryConfig` re-exports it). Off by default for sources and transformations. Wait before retry n is `multiplier * 2**(n-1)` clamped to the bounds (tenacity's `wait_exponential`); an error's `retry_after` replaces it, clamped to the same bounds. `retry_on`/`never_retry` left `None` mean the step's defaults: `step_defaults()` = `job_retry`'s (`SourceError`, `DestinationError`, timeouts, connection errors; never `KeyError`/`TypeError`/`ValueError`/validation), `destination_defaults()` = `DestinationError` minus `PermanentDestinationError`; matched along the cause chain, `never_retry` wins, `SkipJob`/`SkipRecord` never. Where: `job_runner.fetch_records` retries fetch *and* materialize (a generator fails while read); `transformation_runner` retries a batch step (sync or async) on a copy of the batch it got (`retry.input_per_attempt`, per-record steps too: a failed attempt may have changed it in place); a per-record step retries only the failing record in `_apply_with_retries` of `RecordTransformation` / `SyncRecordTransformation` (each attempt gets the full `timeout`; `on_error` applies after the last); `BaseDestination.send_with_retry`; a per-record `api_destination` retries each request on its own. A source's retry rides beside `config` in the job descriptor (`"retry": cfg.to_dict()`, exception classes by import path; `SourceFactory.from_descriptor` rebuilds it — the worker uses it), and `plan_slices` copies it onto slices that `split()` built without one. Exhausted, the error goes on as before — to `job_retry` if the pipeline has one. Observability: `step_retry` log per retry (step, attempt, max_attempts, error_type, retry_in_seconds — type, never the message; `debug` for per-record steps, else `info`), `step_retries: {step: n}` in the job's `stats` (only when non-zero, filled live by `count_retries(stats.step_retries)` around the job in `execute_job`: a `ContextVar` shared by the job's tasks and threads), `reflowfy_step_retries_total{pipeline, step}` with step = `source:<Class>`, the transformation's name, or `destination:<Class>`. Tests: `tests/unit/test_step_retry.py`.

**Routes and runs never share threads.** Every manager router uses `route_class=DBRoute` (`database.py`): a route that takes a session must be a plain `def` (an `async def` one is a `TypeError` at import; only `/health` and the record-budget route are async), and its connection goes back in the handler's own thread, before FastAPI needs another thread to encode the answer. A run (`/run`, `/resume`, `/retry-failed`, startup recovery) is driven on a daemon thread of its own (`start.on_thread_of_its_own`), never in `BackgroundTasks` or the loop's executor; the number of open runs is bounded only by the 5+5 connections their loops share. In local mode at most `LOCAL_RUNS_EXECUTING` (40) of them run jobs at once. Once uvicorn returns, `app.main` flushes the logs and leaves with `os._exit`: Python's own shutdown refuses new threads while a run that outlasted the hand-over goes on in its own, which ended a local run's job in hand `failed`. The API forwards `/run` through `run_in_threadpool`. `GET /executions/{id}/errors` returns at most `MAX_ERRORS` (1000) rows (`limit`/`offset`; log `execution_errors_capped`), `/errors/page` the rest by cursor; the API forwards both. Map: `docs/features/breaking-points.toml`; tests `tests/unit/test_manager_never_locks_up.py`.

**Listing executions.** (Count jobs with `counts_by_execution`, and never `expire_all()` between loading rows and reading them: it cost one query a row.) `GET /executions?pipeline=&state=&limit=50&offset=0` (manager `app.py`, forwarded by the API's `execution_routes.py`): newest first, rows are `Execution.summary_dict()` (`to_dict` minus the deferred `runtime_params`) through `redact_row`. An execution that ends `failed` because jobs failed carries `error_message` `"N of M jobs failed; see /executions/<id>/errors"` (or `"Only X of M jobs finished…"`), set by `DriveLoop._finalize_execution_state`. Request bodies of the manager and API (`/run`, DLQ, state, rate-limit, schedule pause) are `extra="forbid"`: a misspelt field is a 422. The API's run route's `mode` defaults to None (the manager's `EXECUTION_MODE`), and the 202 reports the manager's mode. Both services run uvicorn with `observability/access_log.uvicorn_log_config()`, whose filter masks credential-named query values and URL passwords in the access log; the OpenAPI document declares `bearerAuth` (`core/api_auth._declare_bearer_scheme`). `?latest=true` keeps only the newest run of each pipeline (the console's "last run" of every pipeline).

**Values no store can hold are a 422, on both services** (`core/request_checks.py` `install_request_checks`: a NUL in the address, a value PostgreSQL refuses (`DataError`), NaN and Infinity; log `request_refused` with the route template and the reason, never the value). Each was a 500 of the manager, which the API reports as "The manager is unavailable". A new rate or delay field takes `allow_inf_nan=False` or bounds. `POST /dlq/pipelines/{name}/dispatch` answers 400 with the reason when an entry's run cannot start (`dlq_dispatch_rejected`).

**Why a run was started, and what a DLQ job starts it with** (map: `docs/features/run-controls.toml`). `executions.reason` is optional free text, at most 500 characters, trimmed (`core/run_reason.py` `RunReason`, the one rule): `reason` in the manager's `/run` and in `/dlq/schedule`, but the query parameter `run_reason` on a pipeline's own run route (a pipeline may declare a parameter called `reason`; `run_reason` is in `RESERVED_ROUTE_PARAMS`). It is a person's words: never logged (`has_reason` instead; `access_log.py` masks it in the query string, and `tracing.hide_query_values` does the same to the request spans; URL passwords are masked before it is stored) and not copied to ClickHouse (a new column there means a schema version, and upgraded deployments would copy nothing until `analytics init`). `dlq_jobs` (and its archive) also keep `rate_limit` / `record_rate_limit`, the run's own (null = the pipeline's, 0 = none): due jobs share a run only when params **and** both limits match, and their distinct reasons are joined (`merge_reasons`). Planning resolves the job rate from the one saved on the execution, as it did the record rate: it used to write the pipeline's own over it, so the `rate_limit` of `start_pipeline` / `pipeline_destination` was ignored. The API sends `reason` only when given (an older manager refuses unknown fields). Console: `ui/src/lib/runForm.ts` is the one form logic of the run panel and the DLQ's side panel (`components/QueueRun.tsx`); it never sends a masked `***` or a pushed-records count back.

**Retrying failures by hand.** Without `job_retry` nothing retries a `failed` job by itself (the DLQ is not a failure sink). `POST /executions/{id}/retry-failed[?error_contains=text][&error_type=T]` (`error_type` as `/errors?group=error_type` groups them; empty: the jobs stored without a type) requeues the execution's failed jobs (attempts reset, error cleared), reopens the execution and restarts its loop; a retried job runs from scratch, so one that failed after a partial write sends those records again unless the run used `enable_duplicate_records=false`. `GET /executions/{id}/jobs/{job_id}` is one job's row, as the compact list has it. A paused execution answers 409; a running one just picks the requeued jobs up. The route requeues and reopens (CAS from terminal) in one commit, starting a loop only when the reopen won.

**Rate limit.** `rate_limiter.resolve_rate_limit`: the rate persisted on the execution (the `/run` `rate_limit` override is saved there when the run is created) > `pipeline.define_rate_limit(params)` > the `rate_limit` attribute (`define_rate_limit` returning None falls through). Nothing set = **unlimited**: there is no global default. The result is persisted on the execution (`executions.rate_limit`) at planning and reused when a restarted manager resumes it. The token bucket is **per execution** (`rate_limit_state` row keyed `execution_bucket_key(pipeline, execution_id)` = `<pipeline>:<execution_id>`), so concurrent runs of one pipeline don't overwrite each other's rate; an unlimited execution writes no row, and the row is deleted when the execution ends (drive loop `finally`, and the terminal listener). **Tokens are taken in groups** (`RateLimiter.acquire_token(jobs=)`): with the one it needs, the loop takes those already accrued, up to the jobs left in the send and `AHEAD_SECONDS` (0.1) of the rate, and uses them from memory for at most `HOLD_SECONDS` (1 s, what a bucket holds, so dropping older ones loses nothing); never waited for, so nothing goes ahead of the rate. One transaction a job held every limited run to about 100 jobs/s (map: `docs/features/grouped-job-tokens.toml`; `tests/unit/test_rate_limiter_state.py`). Tests: `tests/unit/test_rate_limit_resolution.py`. **Record rate (`record_rate_limit`, records per minute).** Same precedence (`/run` `record_rate_limit`, persisted on the execution at creation; `define_record_rate_limit(params)`; the attribute; 0 = none), resolved at planning into `executions.record_rate_limit` and every job's `metadata["record_rate_limit"]`. The drive loop creates the bucket `<pipeline>:<execution_id>:records` (`store/token_bucket.py`; both buckets refill by the database's clock, `bucket_now`, so pods whose clocks differ share one rate) when it starts; it is deleted with the job bucket (drive loop `finally`, and the terminal listener only while the execution is still terminal). **The workers take from it**, right before the send: `execution/record_rate.py` `JobPacer` (leases about a second of tokens, at most 100; sleeps what is missing, ≤5 s at a time; waits out DB errors; what a job leaves unused stays with the worker, `HeldTokens` on `WorkerExecutor._held_tokens`, for the run's next job for at most `HOLD_SECONDS` = 1 s, then goes back to the bucket with `token_bucket.give_back` — also on `WorkerExecutor.close` — so short jobs mostly skip the database: a limited job went from 5 statements to 3.2, `docs/perf/worker-rate-lookup.md`) is installed by the worker with `core/record_rate.record_rate_scope`. How a destination pays is `BaseDestination.record_pacing`: `batch` (default: the job's records, then one send), `slices` (Kafka, console: slices of the lease, each retried alone), `per_request` (per-record API: `pay_once`, retries free), `none` (`PipelineDestination`), `refuse` (batch API: `RecordRateNotSupported`, a `ValueError`). A missing bucket mid-job (the run was cancelled/failed) raises `RecordRateStopped`: the job stops sending and ends `cancelled`, counted as `reflowfy_jobs_processed_total{status="record_rate_stopped"}` (apart from `cancelled`, a job cancelled before it ran). Observability: `record_rate_paced` / `record_rate_stopped` / `record_rate_job_too_long` / `record_rate_db_error` / `record_rate_give_back_failed` logs, `record_rate_limit`/`record_rate_tokens`/`record_rate_sends` (paced sends: 1 for a batch, one per slice or request)/`record_rate_carried` (tokens from an earlier job's leftovers)/`record_rate_wait_seconds` in the job's stats, `reflowfy_record_rate_wait_seconds_total{pipeline}`. Only a request's first attempt within one send pays (`first_attempts`/`pay_once`); a job run again pays again. **A limited run keeps few jobs in flight** (`drive_loop.in_flight_cap`, since 2026-12-20): its jobs wait for tokens inside the worker, which runs one message at a time, so a full `MAX_IN_FLIGHT_JOBS` window held every worker asleep while other executions' jobs queued behind them on the shared topic. The loop keeps about `RECORD_RATE_BACKLOG_SECONDS` (5) of the rate in flight, in jobs of the size its finished jobs had (tokens per job via `JobManager.record_rate_totals`, read on every pass until the first limited job finished, then every `RECORD_RATE_SIZE_SECONDS` = 30 s), at least `RECORD_RATE_JOBS_IN_FLIGHT` (2) per 6000 records/min (`LEASE_MAX` a second per pacer), at most `MAX_IN_FLIGHT_JOBS`; the rate is read every pass (PATCH moves it, 0 = full window). Per execution: many limited runs together can still fill the pool. Logs `record_rate_in_flight_capped` (cap, rate, records_per_job) / `record_rate_in_flight_uncapped` when it changes; `record_rate_paced` carries the limit, sends, carried tokens, send time and records/min; `lifecycle._report_record_rate` logs `record_rate_summary` (jobs limited/waited/stopped, records, wait seconds) at every end of a limited run (`record_rate_summary_error` on failure), and `/executions/{id}/stats` has `record_rate` (None without a limit). Map: `docs/features/record-rate-in-flight.toml`. **A long limited job parks between slices** (`worker/parking.py`, since 2026-12-20): a worker runs one message at a time, so 1000 records in one job at 1/min held a worker ~17 h (and a Kafka partition behind it, and every rebalance of the group). A job whose records take longer than `RECORD_RATE_PARK_SECONDS` (30, worker env; 0 = never; 10 on the e2e and distributed stacks) at the run's rate: the first delivery saves the plan (`jobs.parked_records`, deferred: transformed records, the runtime params the steps left, the start requests so far) **before** it sends, sends one slice (`slice_size`: that many seconds of tokens, at least one record, a fan-out counts per destination), and parks: `pending`, `attempts` 0, `parked_sent` = position, `next_attempt_at` = next token − 2 s (`resume_delay`). The claim returns `parked_sent` (`RETURNING`), so any delivery, a stale copy of the message too, resumes: no fetch, no transformations, the plan read as a whole column and sliced in the worker (never projected with `json_array_elements` in SQL: ~24 times the plan's size in Postgres per resume), `resolve_destination_async` (job_runner; `define_destination` + routing) for the next slice only (the window), its define_destination starts dropped and the saved ones put back, dedup claims for its slice only. A crash mid-slice re-sends that slice at most. Last slice: completed (a wholly duplicate last slice after sent ones too, starts kept), `pipeline_starts` written once, plan cleared (`_PLAN_DONE`: completed, deduplicated, cancelled); failed or a `job_retry` retry: plan kept, so the retry or `/retry-failed` sends on from the position (requeue keeps a parked job's stats); cancel clears it; a park refused because the execution ended writes the job `cancelled` with how many records were not sent. Row stats add up the deliveries (`merge_parked_stats`; a failed delivery's slice is not output; `steps` are the first delivery's, which ran them over every record, route included — or, transformed per slice, every delivery's added up, one entry per step of the chain (`add_steps`), a failed delivery's left to its retry), and the last one adds those sums to the execution's `records_in/out` (`_add_record_counts`). **Transformed per slice** (`job_runner.JobSlices`, since 2026-12-22): when every step is a `@transformation(per_record=True)` function with plain-value options (`per_record_steps`, `_keeps_nothing`: a subclass or a mutable option may keep state across records; pipeline attribute `transform_per_slice` None/True/False overrides) the first delivery transforms only its slice and the plan holds the records **as fetched** (`source_records`, chunk format `source-chunks-v1`; an older worker refuses it) with the params from before any step; each delivery runs the steps on a copy of its own slice, start requests are added to the plan at each park (`ParkPlan.with_starts`), step times add up (`transformed_per_slice` in stats). `per_record_steps` checks that every slice resolves the same steps as the whole job, and `JobSlices.check_steps` that it ran them. A `SkipJob` that `define_destination` raises for one slice is not the job's answer: the hook is asked again with every record of the job (transformed again for it, not kept), as in a job sent whole; the first slice instead makes the job transformed whole. A job transformed whole whose hook drops it again (it changed its mind, or the router skipped the record it chose for: the plan holds only what was routed) fails with `HookResultError`, for part of it was sent. If that call asks for `start_pipeline`, the job fails (the run would start once per slice). A slice whose records dedup thinned out keeps its first destination when the hook would now drop it (`slice_drop_ignored`). Falls back to a whole transformation when a slice becomes more records than a delivery may send, the destination cannot be parked, large records shrink (`parking.shrinks`), or other steps ran (`_StepsChanged`, first delivery; a later one fails). Log `record_rate_plan_saved` (`plan_bytes`; a warning above 16 MiB of transformed records). 200 ids growing to 5 MB each: 2.7 KB saved instead of ~1 GB (`docs/perf/postgres-memory.md`). Tests: `tests/unit/test_transform_per_slice.py`, E2E `tests/e2e/test_transform_per_slice.py`. No park without a claim token. Not parked (logged `record_rate_park_unavailable` with `reason`): a destination that sends to a pipeline or is `refuse`-paced, a plan JSON cannot hold, a save error. Manager: parked jobs count against the record-rate in-flight cap and are dispatched first (`DriveLoop._within_cap`: otherwise every job of a run got parked into the database at once), `count_scheduled_retries` leaves parked jobs out, the stall warning asks `parked_progress` first. Observability: `job_parked` / `job_resumed` / `parked_plan_missing` logs, `reflowfy_jobs_processed_total{status="parked"}`, `record_rate_parks` (+ `parked`/`records_left`/`resume_in_seconds` while parked) in the job's stats, `jobs_parked`/`parks` in `record_rate`. Map: `docs/features/record-rate-parking.toml`; tests `tests/unit/test_record_rate_parking.py`, E2E `tests/e2e/test_record_rate_limit.py::TestParking`, distributed `tests/e2e_distributed/test_record_rate_parking.py` (+ chaos); bench `scripts/bench_record_rate_parking.py`. **`reflowfy test` sends at the same limits** (since 2026-12-20; it used to ignore both, so a limited pipeline tried locally sent everything at once): `cli/commands/test.py` `RunRates` resolves `rate_limit`/`record_rate_limit` once per run (per `run_pipeline_test`, a ContextVar: a started pipeline gets its own) into in-process `execution/record_rate.LocalBucket`s (the `rate_limit_state` row's semantics), and `_send_job` takes from them through the worker's `JobPacer` + `record_rate_scope` (`tokens_for` moved there from the worker, shared). `--record-rate-limit N` is the `/run` override (0 = none); `--dry-run` waits for nothing. Logs `record_rate_paced` / `rate_limit_paced`, `--json` `record_rate` / `rate_limit` per batch. Tests: `tests/unit/test_cli_record_rate.py`, E2E `tests/e2e/test_record_rate_limit.py::TestReflowfyTest`. Bench: `scripts/bench_record_rate.py` (distributed dev stack, `docs/perf/record-rate.md`). **Changing a rate mid-run:** `PATCH /executions/{id}/rate-limit` (manager `app.py`; public API `api/execution_routes.py`, which forwards and passes 404/409/422 on) → `rate_limiter.change_rate_limits`: locks the execution row (409 once terminal), saves the rates (a lifted one as `0`, so a resume does not fall back to the pipeline's) and `executions.rate_limit_changed_at`, and moves the buckets in the same commit (`RateLimiter.set_bucket_rate`: accrued tokens kept, capped). From then on the drive loop follows the column (`DriveLoop._rate_now`, every pass and once a second inside a send chunk, which a change ends), and planning's `set_rate_limit`/`set_record_rate_limit` no longer write over it (per column: a rate the PATCH left out, still NULL, planning fills). **A bucket is created with `INSERT … ON CONFLICT DO NOTHING`, then read** (`store/insert_missing.py`, `RateLimiter._create_state`): the PATCH and the drive loop both create a missing one, and a read first (`FOR UPDATE` locks no row that does not exist) let both insert it — the second failed on the primary key, a 500. **The dispatcher never changes an existing bucket's rate** (`_locked_state` only creates; the loop sets both at start in `_start_buckets`, reading the rates under the execution's row lock as the PATCH does), else a send holding the old rate undid the change; `acquire_token` sleeps at most 1 s. A lifted limit keeps its bucket at rate 0, the job one too (`take` and `consume_tokens` grant anything; a pacer already sending follows it; deleted, a loop taking from it failed the run): a missing one means the run ended. A job that starts while it is 0 gets no pacer, so a batch `api_destination` (refused under a limit) sends again; a loop that restarts (`/retry-failed`) makes the bucket again at 0. **The worker reads the record bucket before every job** (`token_bucket.rate_of`, before the send; fails open with `record_rate_lookup_failed`), at most once a second per run per worker (`cached_rate_of` on `WorkerExecutor._record_rates`, "no bucket" kept too; a session per job cost ~0.7 ms, 15–20% of a short job's throughput on every pipeline — `docs/perf/worker-rate-lookup.md`), so jobs planned or queued before the change are paced too, within about a second; the pacer follows the rate each `take` returns. A job that started sending with no bucket finishes unpaced. Observability: `rate_limit_changed` info log (field, old, new), `rate_limit_changed_at` in `/executions/{id}/stats`; no metric (a rate is state). Tests: `tests/unit/test_record_rate_limit.py`, `test_api_execution_routes.py`; E2E `tests/e2e/test_record_rate_limit.py`; distributed `tests/e2e_distributed/test_record_rate_limit.py`. Spec: `docs/superpowers/specs/2026-12-16-record-rate-limit.md`.

### Lifecycle hooks

Optional pipeline methods `on_execution_complete(summary, params)`, `on_execution_failed(...)`, `on_execution_cancelled(...)`, called **once per execution end** on the manager (never by `reflowfy test`). `summary` is an `ExecutionSummary` (`core/execution_summary.py`): job counts (completed/failed/deduplicated/cancelled/skipped), records in/out/skipped/deduplicated, retries, duration, the execution's `error_message`, up to five failed jobs' errors, `parent_execution_id`. `params` are the execution's runtime params with defaults applied (a PushPipeline's `records` included: an execution of a pipeline that defines a hook keeps them in `pushed_records` for it).

- **Where.** `ExecutionManager.end_execution` is the one place every terminal transition goes through (drive-loop completion/failure, `/cancel`, `PATCH …/state`, planning-crash recovery, a run that raised, a pipeline gone on resume); it calls the registered terminal listeners after the commit. The service installs `lifecycle.on_terminal` at startup (`lifecycle.install()`); nothing else registers it, so unit tests and the CLI fire nothing (`tests/unit/conftest.py` uninstalls after each test). Cancel passes `notify=False` and notifies after cancelling the jobs, so the summary counts them.
- **At most once.** `on_terminal` starts a thread (`run_terminal_work`: drop the rate bucket, then `fire_execution_hooks`), which claims with `UPDATE executions SET hooks_fired_at = now WHERE execution_id = :id AND hooks_fired_at IS NULL AND state IN (terminal)` — of any number of callers (two pods, a cancel racing the loop's end) one gets the row, and never while the execution is open. It is at most once rather than exactly once: the claim is taken before the hook runs. `hooks_finished_at` is set when the hook returns (or there was none). `lifecycle.HookSweeper` (every `HOOK_SWEEP_INTERVAL_SECONDS`, 300; started with the manager) covers a manager that died: an ended execution never claimed (older than 60 s, within `HOOK_SWEEP_WINDOW_HOURS`, 24) is fired then (`hook_recovered`), and one claimed but not finished after `HOOK_TIMEOUT_SECONDS` + 60 s gets `hook_error` "…stopped while this hook was running; it was not run again" (`hook_lost`) — not re-run, since it may have done its work (a chained run must not start twice). The migration that adds `hooks_finished_at` backfills it from `hooks_fired_at`, so older rows are not reported. `/retry-failed` (`reopen_execution`) clears `hooks_fired_at`/`hooks_finished_at`/`hook_error`, so the retried run's end fires them again.
- **Isolation.** The hook runs in its own daemon thread, waited on for `HOOK_TIMEOUT_SECONDS` (60); an exception (even `SystemExit`) or a timeout is logged (`hook_failed`) and stored in `executions.hook_error` and **never changes the execution state**. No DB transaction is held while it runs. Shutdown waits for hooks in flight (`wait_for_hooks`).
- **Chaining.** `run_pipeline(name, …)` (`from reflowfy import run_pipeline`, loaded lazily; it lives in `lifecycle.py`): `lifecycle.run_pipeline(name, params, parent_execution_id=None, rate_limit=None, execution_id=None, mode=None)` validates like `/run`, creates the execution and plans/dispatches it in its own thread, returning the id at once. Called from a hook it uses the hook's database and records the hook's execution as `parent_execution_id` (`current_execution_id()`).
- **Observability.** `hook_fired` / `hook_failed` / `execution_chained` log events; `hooks: {fired_at, finished_at, error}` and `parent_execution_id` in `/executions/{id}/stats`; `hooks_fired_at`/`hooks_finished_at`/`hook_error`/`parent_execution_id` in the execution's `to_dict`. No new metric (a hook outcome per execution is not a rate). Tests: `tests/unit/test_lifecycle_hooks.py`.

### Analytics history (ClickHouse)

Opt-in (`ANALYTICS_ENABLED` + `CLICKHOUSE_URL`, extra `reflowfy[clickhouse]`, in the base image): the manager copies run history to a **customer-provided** ClickHouse; Postgres stays the truth and the live state, and nothing in a run waits on ClickHouse. Design: `ui/PLAN.md` phase 2 (decisions D1–D16 of the ClickHouse design it combines). Map: `docs/features/analytics-history.toml`.

- **Schema** (`analytics/schema.py`): `executions`, `job_outcomes`, `job_steps`, `pipeline_starts` (ReplacingMergeTree on `synced_at`/`updated_at`), `pipeline_hourly` (AggregatingMergeTree fed by a materialized view), `schema_migrations`; TTL `ANALYTICS_RETENTION_DAYS` (30). On one node every table sets `non_replicated_deduplication_window`, so a batch re-sent with its token is stored once (Replicated engines dedupe on their own; `CLICKHOUSE_CLUSTER` adds `ON CLUSTER`). Made **only** by `reflowfy analytics init` (`--print-sql` for a DBA; a changed retention moves every TTL) and checked by `reflowfy analytics status` (exit 1 unless ready, 2 for unusable settings; ClickHouse failing after the connect is exit 1 too) — the manager never creates it, and its sync checks it before the first send and again after any failed stream (so a table dropped later is named); against compose's own ClickHouse run `init` in the manager container; the e2e scripts run `init` (`e2e_lib.sh init_clickhouse`).
- **Sync** (`reflow_manager/analytics_sync.py`, a `PeriodicTask` started with the manager): one per deployment, by a lease in `analytics_sync_state` (`ANALYTICS_SYNC_LEASE_SECONDS`); every `ANALYTICS_SYNC_INTERVAL_SECONDS` (10) and at once when an execution ends (`nudge`, a terminal listener; `PeriodicTask.wake`). Per stream a watermark (`watermark_ts`, id) on the row's end time; each tick reads `ANALYTICS_SYNC_BATCH` rows past it plus, within `ANALYTICS_SYNC_OVERLAP_SECONDS` behind it, rows ClickHouse lacks (committed late), at most a batch at a time, the tick going on until all are sent. A batch is written to `analytics_sync_state` as pending with a dedup token before the insert and cleared after it, so a manager that died mid-insert re-sends the same rows with the same token (`analytics_batch_resent`). Rows are built by `analytics/facts.py` from `public_row` (redacted as the routes show them; a push run's records are a count, `json_list_length` in `store/json_sql.py` — `json_array_length` raises on a JSON `null`); times are sent aware UTC (clickhouse-connect reads naive ones as local). The schema is checked before anything is sent (`SchemaNotReady` names the missing tables / tables without a dedup window). A failed insert backs off, `analytics_sync_failed` logs once a minute (error type only, except `SchemaNotReady`). Every batch of every stream renews the lease in the transaction that saves it as pending, and is confirmed only while its token is still the pending one: a manager that stalled past its lease sends nothing more and does not clear the next holder's batch. Rows are fitted to the column types the migrations declare (`facts.fitted`, `schema.column_types`): a number past its column is its limit, text that is not Unicode gets `?`, logged `analytics_values_changed` by column and count; one such value used to fail its batch for ever. A cancelled or failed run's row goes again with the jobs that finish after its end, so `executions` holds several copies: read it `FINAL`.
- **The purge waits for it** (`content_dedup_scheduler`, `AnalyticsHold`): an ended run not yet copied is kept for at most `ANALYTICS_MAX_HOLD_HOURS` (72; 0 = no hold) past its window (`retention_waiting_for_analytics`); one deleted unsynced is logged `analytics_history_dropped` and counted `reflowfy_analytics_rows_dropped_total{stream="executions"}`. The manager starts the sync **before** the sweeper (`app._startup`): the sweeper sweeps at once, and `_analytics_hold` holds only once a sync is registered. e2e/distributed tests of the hold stop ClickHouse and put the sync days behind with `tests/e2e/clickhouse_history.sync_behind_by` (restores the state rows on exit, so the sync does not re-copy every run since).
- **`/retry-failed` waits for it**: the re-run overwrites a failed job's row, so the route first counts the failed jobs it would requeue (`job_manager.retried_jobs`, the same filter as the requeue, `error_contains` included) that ClickHouse lacks (`failed_jobs_waiting`, in a thread, on a client of its own: one clickhouse-connect session runs one query at a time), and if any, has the sync run a pass now and waits for it (`AnalyticsSync.catch_up`: a tick that *started* after the call), then counts again — all within `RETRY_CHECK_SECONDS` (7, under the API's `contracts.requests.SHORT_FORWARD_TIMEOUT_SECONDS` of 10 for the forward; each ClickHouse request `RETRY_REQUEST_SECONDS`, 2, the catch-up what is left; out of time the jobs count as waiting, a 409, not a 502 while the manager goes on). It answers 409 only when that still leaves one (ClickHouse unreachable, another manager holding the lease) (`analytics_retry_waiting_for_sync`); it used to answer 409 to any retry right after a run ended, before the sync's next round. `?force=true` retries anyway (`analytics_history_skipped`, `rows_dropped{stream="jobs"}`); the public API forwards `force` and `error_contains`. The client has `connect_timeout` 5 s and `send_receive_timeout` = `request_timeout_seconds`.
- **Reading it back: `/analytics/*`** (`reflow_manager/analytics_routes.py` on `analytics/queries.py`, answers in `contracts/analytics.py`; every route is in the API's `FORWARDED`; map `docs/features/analytics-api.toml`). `overview`, `errors` (every pipeline's failures by type, `over_time` in `parts`), `pipelines`, `pipelines/{name}/timeseries|errors|steps|skip-reasons`, `executions`, `executions/{id}` + `/jobs` + `/lineage`, `jobs/{job_id}` (`?execution_id=` reads by the tables' keys), `status`; `jobs/{id}/trace` and `system` are telemetry's (next section). **Each answer is one fixed statement**: values are ClickHouse server-side parameters, `metric`/`interval` pick from `METRICS`/`INTERVALS`, the database name comes from the settings — never build SQL from a request value. Reads are bounded: `TimeRange` (default the last 24 h, at most `ANALYTICS_MAX_RANGE_DAYS`, default the retention), pages ≤ 200 with keyset cursors, ≤ 2000 points, and `connect_reader`'s client (`readonly=2`, `max_execution_time` = `ANALYTICS_QUERY_TIMEOUT_SECONDS`, `max_result_rows`); `CLICKHOUSE_QUERY_USER`/`_PASSWORD` name a SELECT-only user (Helm `clickhouse.users.reader`; unset, the writer reads). `executions` and `pipeline_starts` are read `FINAL`; the job tables as stored, one row per finished attempt, so "failures" counts attempts and "failed jobs" the jobs whose latest outcome failed; an interval of an hour or more reads `pipeline_hourly`. A run's row (list and detail, live or history) carries `jobs_completed`/`jobs_failed`/`deduplicated_jobs`/`records_skipped`/`records_deduplicated` under the live list's names and counted as it counts (`queries.RUN_COLUMNS`; history keeps jobs by outcome, so `history_execution` adds the `SkipJob`-dropped and deduplicated jobs back into `jobs_completed`, and a live row's counters come from the jobs table through `with_live_counts`; the console reads them in `ui/src/api/history.ts`, `components/PastRun.tsx`). `GET /analytics/executions` merges Postgres (open runs and runs ended past the executions watermark, `source: live`) with ClickHouse (`history`), a run in both shown once as Postgres has it, one cursor across both: the order is `(created_at` to the millisecond`, id)`, ClickHouse's precision, in both stores (`_live_executions` reads the rest of a millisecond the page ends in; a cursor compared at Postgres's microseconds left a run on no page), and a history row of a run Postgres holds newer than its copy (reopened by `/retry-failed`) is dropped (`_changed_since_copied`), so a state filter cannot list a run by its old state. Times are sent as text (`queries.at`): older clickhouse-connect sent a `datetime` to the second. Off: every route is a 404 with the setup hint; a bad range (times are 1970 to 2298), metric, interval, cursor, state, `triggered_by` or `outcome` a 422 (`_listed`: a filter naming one of a known few is checked, not answered with an empty list); ClickHouse not answering a 503, which the proxy passes on (`PASSED_ON`). `/analytics/status` reads Postgres only (`analytics_sync.sync_status`: watermarks, lag, lease owner, and the sync's last failure, type and stream, kept on the lease row by `_record_error` and cleared by a tick that copied everything). Routes are plain `def`, one reader per request (`get_queries` yields a `Queries`, whose first read connects, and closes it), and no Postgres transaction is open while ClickHouse is asked. Logs `analytics_query` (debug) / `analytics_query_failed` (type only), metrics `reflowfy_analytics_query_seconds{query}`, `_query_errors_total{query}`. Tests: `tests/unit/test_analytics_queries.py`, `test_analytics_routes.py`; E2E `tests/e2e/test_analytics_api.py`; distributed `tests/e2e_distributed/test_analytics_api.py`.
- Observability: `analytics_sync_start` / `analytics_disabled` at startup, `analytics_sync_lease`, `analytics_synced` (per stream, rows), metrics `reflowfy_analytics_rows_synced_total`, `_sync_errors_total`, `analytics_lease_freed` (the first tick frees a lease an earlier process on this host left, as the dispatch leases are), `_sync_lag_seconds` (all by `stream`; the lease holder's alone, read from Postgres after a tick that stopped short, so it keeps growing while the schema is broken or ClickHouse refuses), `_rows_dropped_total`. `reflowfy deploy` sends all of it from `.env` on every deploy (`HISTORY_VALUES`, `cli/deploy_values.py`; helm starts from the chart's defaults each time, so **a new chart value a user sets needs a source**: `CHART_VALUES` or `HISTORY_VALUES` in `cli/deploy_values.py`, or the next deploy resets it; `test_cli_deploy_values.py` fails for an `.env.template` key with neither). Deploy: Helm `clickhouse:` / `analytics:` values (`reflowfy.analytics.env`, secret `<release>-clickhouse`, CA mount), compose `clickhouse` service under profile `analytics`; e2e infra `e2e-clickhouse` on 8124. Tests: `tests/unit/test_analytics_*.py`, `test_cli_analytics.py`; E2E `tests/e2e/test_analytics_history.py`, `tests/e2e/cli/test_analytics_cli.py` (`tests/e2e/clickhouse_history.py` reads it back); distributed `tests/e2e_distributed/test_analytics_history.py` (each job exactly once, read without `FINAL`, also across a manager restart).

### Live updates (`GET /events`)

`reflow_manager/live_feed.py` (`LiveFeed`, one per process) streams server-sent events: `executions` (the rows of `GET /executions` that changed; first, all it follows: the newest 200 and every open one, until its end has been told and no job of it is in hand) and, with `?execution=`, `execution` (that run's `/stats`). One read a second (`_read`, in a thread) serves every viewer and runs only while there is one; it rests 5 × the read's time, and does not count the jobs of ended runs again. What waits for a slow viewer is the latest row per execution, never a backlog. Rows are redacted and validated by the routes' own contract models. A failed read (`live_feed_failed`) ends every stream, and the console polls until it can open one again. `api/event_routes.py` passes the bytes on (not through `FORWARDED`, which reads a whole answer first).

- **An endless answer must be sent through `core/serving.until_exit`**, and both services run on `serving.serve` (`StreamingServer`): uvicorn waits for open answers *before* the app's shutdown, so one open console would hold a manager's SIGTERM until the kill, and its runs would not be handed over. A client that has stopped reading takes no end either: `STOP_SECONDS` (10) cuts off what is not taken by then, of any answer.
- **Never wait for the database on the manager's event loop**: a `GET` route with a session is a plain `def` (`test_no_read_with_a_database_session_runs_on_the_event_loop`). The polled reads did, and the Kafka check of `/system/health` timed out on a busy manager.
- Request spans leave `/events` out (`tracing.UNTRACED_URLS`). Metrics `reflowfy_live_streams`, `reflowfy_live_feed_read_seconds`; logs `live_feed_started` / `_stopped` / `_failed`, API `live_stream_unavailable` / `live_stream_lost`.
- Console: `ui/src/api/events.ts` (fetch, since EventSource cannot send the token) and `store.ts` (`openStream`): **one stream per tab** (a browser opens six connections per host), closed while the tab is hidden; `state.pushed` is what stops the polling. An answer asked for before an event never overwrites it (`pushedSince`).
- One execution that cannot be read (`live_feed_execution_failed`) ends only the streams open on it.
- **The console never makes up a number.** While the manager is down it shows its last answer, and the Errors page says the day could not be read (`DayNotRead.tsx`). JSON goes through `ui/src/lib/exactJson.ts` (`parse`/`stringify`), never `JSON.parse`/`JSON.stringify`, wherever a user's value passes: a whole number past 2^53 is a `BigInt` there, and used to be sent changed. Files under `/ui/assets/` are cached for good and everything else is `no-cache` (`api/ui.py`), or a browser runs the old console after an upgrade: a file that is not named by its content's hash must not go in `assets/`.
- **The console's parts are shadcn/ui** (`ui/src/components/ui`, on Base UI and Tailwind 4), for a PC screen only: read `ui/DESIGN.md` before changing a page. A library that adds a `<style>` at run time is blocked by the API's `style-src 'self'`; never loosen it.
- Map: `docs/features/live-updates.toml`. Tests: `tests/unit/test_live_feed.py`, `test_api_event_routes.py`; E2E `tests/e2e/test_live_updates.py` (stops the manager and Postgres); distributed `tests/e2e_distributed/test_live_updates.py`; `ui/tests/unit/liveUpdates.test.ts`.

### Telemetry (spans and platform metrics in ClickHouse)

Opt-in on top of the analytics history (`TELEMETRY_ENABLED`, `TELEMETRY_DATABASE` = `otel`, `TELEMETRY_RETENTION_DAYS` = 30). Map: `docs/features/job-traces.toml`.

- **Collector**: the published `otel/opentelemetry-collector-contrib` image (no build of ours) with our configuration: `templates/otel-collector.yaml` (scaffold, compose profile `telemetry`) and the chart's `templates/otel-collector.yaml` (`telemetry.enabled`, finds pods through the Kubernetes API, one replica: two would scrape twice). It asks for a bearer token (`OTLP_TOKEN`; the services send `OTEL_EXPORTER_OTLP_HEADERS`), has no batch processor (the exporter batches) and `create_schema: false`. **The image version is pinned in three places and fixes the columns of `analytics/telemetry.py`**: raise them together (`test_one_collector_version_everywhere`).
- **Tables**: `analytics/telemetry.py`, made by `reflowfy analytics init`; all `IF NOT EXISTS`, no version. The history's own schema has versions (`schema.MIGRATIONS`; 2 adds `trace_id`, `trace_kept`, `error_trace_ids` to `job_outcomes`): the sync copies nothing until every version is applied, naming it (`Status.problems`), so **a new version means upgraded deployments run `init` again: say so in the docs**.
- **Grants**: the collector's user needs `INSERT` on `otel.*` and `SELECT(TraceId, Timestamp)` on `otel.otel_traces` (the trace-id view reads as the inserting user; without it every trace insert fails after storing the spans); the reader `SELECT` on `otel.*`.
- **Reads** (`analytics/telemetry_queries.py`, through `queries.Queries`): `GET /analytics/jobs/{id}/trace[?trace_id=]` takes the trace ids from the job row, else from the history (`traces`: newest kept first, then the failed runs), and `LIMIT 1 BY SpanId` drops what a retried insert stored twice; `GET /analytics/system` gives CPU, memory and dropped log lines per process.
- **Console**: `ui/src/components/JobDetail.tsx` draws the trace (`lib/jobSteps.ts` orders the spans) and says when it is an earlier run's (`stats.trace_id` is the last run's; only failed runs are always kept); `System.tsx` the processes. `useHistory`'s `again` re-reads while spans are on their way. Kibana links need `KIBANA_URL` on the API and a data view with ID `reflowfy-logs`. The mocks in `mockAnalytics.ts` answer in the routes' own shapes.
- The e2e stacks run the scaffold's configuration merged with `tests/e2e/otel-collector.e2e.yaml`, which also copies every span to the mock OTLP receiver. Tests: `tests/e2e/test_telemetry.py`, `tests/e2e_distributed/test_telemetry.py`.

### Content deduplication & DLQ

Job IDs are plain `uuid4`. Idempotency is enforced **worker-side, per record**: when `enable_duplicate_records=False` the manager sets `dedup_check` on the payload, and right before the send the worker hashes every record it is about to write (`execution/content_dedup.py` `compute_record_hash`: pipeline name + the record's identity + `destination_identity()` — the destination's class and config, its credentials reduced to the **account** they name (`_account_fingerprint`: a user name, a `secret()`'s variable, else a hash of the credential, so a rotated literal token resends once; dropping them lost a second tenant's records) — + the params the plan attached with `job(...)`, minus the slice keys `pushed_records`/`records`). It claims those hashes in bulk in `processed_records` (raw 32-byte digest PK, `INSERT … ON CONFLICT DO NOTHING RETURNING`, 1000 per statement) and drops the records another job already holds. Overlapping slices, reordered records and a job with one changed record are all handled; a job with nothing new ends `deduplicated`, a partly new one `completed` with `records_deduplicated` in its stats. A claim already held by the *same* `job_id` counts as won (a job re-run after its worker died is not a duplicate of itself), the worker releases its claims on any exit including shutdown, but for those of the records a destination acknowledged (`core/delivery.py`'s `delivery_scope`, per destination): these pass to `content_dedup.sent_holder(job_id)`, so a retry leaves them out (log `dedup_sent_kept`; counted in `records_deduplicated`; a retry with nothing left to send ends `completed` and keeps its starts), while a destination that never reports is sent everything again; and a job whose transformations dropped every record is not a duplicate. When records were dropped, `define_destination` is called again (and routed, when it answers a list or a per-record destination) with the records kept (not when none are) — its `start_pipeline` requests replace the first call's, unless an earlier run of this job sent the dropped records or the job is parked whole: then the first call's (or the saved ones) stay, being for all its records —: it saw them all, and an `api_destination` body is sent verbatim.

**A claim is an intention, not a delivery** (since 2026-12-22): it is taken before the send, and its job may still fail. An overlapping job used to drop the claimed records and finish, so nobody sent them when the first one then failed. `claim_record_hashes` now looks at the state of the job behind each claim it did not win: completed/deduplicated/no row = sent (dropped, as before); running = `RecordsInFlight`, and **nothing** is claimed (all or nothing, so a waiting job never holds what another waits for; hashes are sorted, or two bulk inserts deadlock); failed/cancelled/pending/dispatched = left by a dead worker, taken over. A running job whose execution is not running (paused, ended) counts only while its heartbeat is within `JOB_RUNNING_LEASE_SECONDS`: no drive loop sweeps it. `JobStore._wait_for_other_job` puts the waiting job back to `pending` (`attempts` 0, `next_attempt_at` 1 s doubling to `DEDUP_WAIT_MAX_SECONDS` = 30, jittered; `cancelled` if its execution ended), keeping the row's stats. A parking job settles its slice's claims by rewriting their `job_id` to `content_dedup.SENT` in the park's transaction (or in the write that cancels it, when its execution ended before it could park): that job is not over, those records are. No schema change. Observability: `dedup_waiting` log (`held_by`), `dedup_waits` in the job's stats, `reflowfy_jobs_processed_total{status="dedup_waiting"}`. Map: `docs/features/dedup-in-flight.toml`; tests `tests/unit/test_dedup_in_flight.py`, E2E `tests/e2e/test_dedup_overlap.py`, distributed `tests/e2e_distributed/test_dedup_overlap.py`.

What is hashed is the record **as sent** (after transformations), so a transformation that stamps `processed_at` makes every record new work. `dedup_key` names what identifies a record instead:

```python
class OrdersById(AbstractPipeline[RuntimeParams]):
    name = "orders_by_id"
    enable_duplicate_records = False
    dedup_key = "order_id"                     # a field of the record

class OrdersPerTenant(AbstractPipeline[TenantParams]):
    name = "orders_per_tenant"
    enable_duplicate_records = False
    dedup_key = staticmethod(lambda record, params: (params.get("tenant"), record["order_id"]))
```

A callable gets `(record, runtime_params)` — use the params when part of the identity lives only there — and must be wrapped in `staticmethod` in a class body. A missing field fails the job (`KeyError`) instead of sending unchecked. A key that leaves a field out means a change to that field is **not** resent until the claim expires. `dedup_key` with `enable_duplicate_records = True` raises in `__init__`. Two traps: per-job params count, so jobs tagged differently (`job(rows, slice="a")`) never dedup against each other; and an `api_destination` whose body carries the records makes the body part of every hash, so it needs `dedup_identity=` (see `tests/e2e/test_pipelines/record_dedup_pipeline.py`, `tests/unit/test_record_dedup_worker.py`).

Observability: `Job <id>: N of M records already processed — dropped`, `records_deduplicated` on the job's stats, and `reflowfy_records_deduplicated_total{pipeline}` (a fully deduplicated job is still `jobs_processed_total{status="deduplicated"}`).

Size: one row per record sent, about 0.6–0.7 GB per 4M records (estimate), purged after `CONTENT_DEDUP_RETENTION_HOURS` (24) in chunks of `CONTENT_DEDUP_PURGE_CHUNK_SIZE` (10 000) per transaction.

This is content idempotency across executions. Within one execution, the job-level claim above already stops a redelivered message from running a job twice.

The **DLQ is not a failure sink** despite the name — nothing auto-populates it. It is a "run this pipeline later with these params" queue: `POST /dlq/schedule` takes a `job_payload` that is really *runtime params* (an unregistered pipeline answers 404, as `/run` does), and `dlq_scheduler.py` starts a run with them when due (`start.stage_execution` in the poll's transaction: pipeline and params checked and the execution added — a failure there retries/archives the DLQ job — then, after the commit, planned and driven on a thread of its own by `start_in_background`, so a long run no longer holds the poll's row locks; a later failure ends the execution `failed`, as for `/run`). DLQ statuses are `store.states.DLQStatus`: `pending → completed | cancelled` (there is no `processing`: it was never committed). `DELETE /dlq/jobs/{id}` is one `UPDATE … WHERE status = 'pending'`, so a cancel racing a poll that started the run answers 400 instead of overwriting `completed`. Due jobs of one pipeline are grouped by identical params — one execution per distinct set, so every job runs with its own params (`/dlq/pipelines/{name}/dispatch` returns all of them as `execution_ids`). `dlq_routes.py` handles inspection. `pipeline_scheduler.py` runs cron-scheduled pipelines (5-field cron, validated at class-definition time in the metaclass).

**Pausing schedules.** `POST /schedules/{pipeline}/pause` (every schedule of it) or
`/schedules/{pipeline}/{schedule}/pause`, optional body `{"reason": …}`, and the matching
`/resume`, on the manager (`schedule_routes.py`) and on the public API
(`api/schedule_routes.py`, which forwards with the token, passes 404/422 on and answers 502
otherwise; it also forwards `GET /schedules` and `/schedules/{pipeline}`). The flag is
`pipeline_schedules.paused` (+ `paused_at`, `paused_reason`), **not** `enabled`: `enabled`
means "still declared in code" and `sync_schedules_from_registry` sets it on every start, so a
pause kept there was undone by the next restart; one declared again after it was gone counts from now (`schedule_reenabled`); the sync never writes `paused`. A sync that failed because the database was away (`schedule_sync_failed`) is retried by each tick, which polls nothing until it worked. One schedule the database refuses (`schedule_refused`) is left out and disabled, the others go on; params that are not JSON and names over 255 characters or with a control character are refused where the schedule is declared; each due run is staged in a savepoint, so one the database refuses does not undo the others. `/health` and `/system/health` name the Pipeline Scheduler in both cases (`PipelineScheduler.up_to_date`). The poll
skips paused rows; a manual `/run` still runs (and leaves every schedule as it was). Pause and
resume lock the rows (`FOR UPDATE`, against the poll's `SKIP LOCKED`) and change only the
rows not already in that state (`changed` in the answer); resume sets `next_run_at` to the
next cron time from now, so a schedule paused past its time does not fire at once.
Observability: `schedule_paused` / `schedule_resumed` logs, `schedule_still_paused` at
startup for each declared schedule still paused, `schedule_manager_unreachable` on the API;
logs carry the stored row's names and the API's route template (`route`), never a request
value or the pause reason (log injection, Sonar S5145: `has_reason` instead); no metric (a pause is state, readable from `/schedules`). Tests:
`tests/unit/test_schedule_routes.py`, `test_api_schedule_routes.py`,
`test_pipeline_scheduler*.py`; E2E `tests/e2e/test_schedule.py::TestPauseAndResumeSchedules`
(`e2e_scheduled_pause_test`); distributed `tests/e2e_distributed/test_schedules.py`
(`dist_scheduled`, left paused when the test ends).

### Distributed E2E suite

`tests/e2e_distributed/` tests AbstractPipeline and PushPipeline over **Kafka and real workers** against a deployment you point it at (see its README); `tests/e2e` below only covers local mode. Pipelines write to a sink that keeps a delivery ledger, and each test asserts every record arrived exactly once. It skips as a whole when no deployment is reachable. `pytest -m chaos` kills pods and needs `E2E_DIST_KILL_WORKER_CMD` / `E2E_DIST_RESTART_MANAGER_CMD`.

**Running it on the local Docker stack** (no cluster needed): after `./scripts/run_e2e_tests.sh --keep-docker`, copy `tests/e2e_distributed/pipelines/dist_*.py` into `e2e_workspace/tests/e2e/test_pipelines/`, bring the stack up with `-f docker-compose.yml -f ../scripts/e2e-distributed.override.yml -f ../scripts/e2e-distributed-sink.override.yml up -d --build worker reflow-manager api e2e-sink`, and run with `E2E_DIST_MANAGER_URL=http://localhost:8002 E2E_DIST_SINK_URL=http://localhost:8090`. Elasticsearch tests: index `docs` with `seq` 1..20000 into `localhost:9201`, then `E2E_DIST_ES=1 E2E_DIST_ES_INTERNAL_URL=http://reflofy-e2e-elasticsearch:9200`. Chaos: `E2E_DIST_KILL_WORKER_CMD='docker restart -t 0 reflofy-e2e-worker'`, `E2E_DIST_RESTART_MANAGER_CMD='docker restart -t 0 reflofy-e2e-reflow-manager'`. The sink is mounted from `e2e_workspace/tests`, so copy an edited `sink/server.py` there and restart it. `scripts/seed_es_docs.py` seeds the `docs` index. No CI workflow runs the E2E, distributed or chaos suites: run them by hand or through the feature gates. The framework-gaps features (custom source with `secret()`, transformation options/`should_apply_transformation`/`on_error`/the one-record contract, `fan_out`, multicast, `JobRetryConfig`, 404 not retried, hooks, chaining, `define_rate_limit`) are `test_framework_gaps.py` there and in `tests/e2e`; the latter also runs over Kafka with `scripts/e2e-distributed.override.yml`.

## E2E test mechanics

**Images.** `Dockerfile.base` puts reflowfy + deps in `/opt/venv` and ships uv; the scaffolded service Dockerfiles (`reflowfy/templates/Dockerfile.*`) are uv-only — no `requirements.txt` — and run `uv sync --locked --no-dev --no-install-project --no-install-package reflowfy --inexact` against the user project's `pyproject.toml`/`uv.lock` (scaffolded by `reflowfy init`, which runs `uv lock`), before `COPY src/`, then `USER 10001` (GID 0, for OpenShift). The base image, not the lock, decides the reflowfy version. `reflowfy build` / `run --build` refuse to start without both files (`cli/utils.check_uv_project`).

`scripts/run_e2e_tests.sh` does **not** test the source tree in place. It builds a wheel, runs `reflowfy init --no-lock` into a throwaway `e2e_workspace/`, unpins reflowfy in its `pyproject.toml` and runs `uv lock`, bakes the local wheel into a `reflowfy-base:local` image, rewrites `docker-compose.yml` (E2E ports 5433/8002/8003, container prefix `reflofy-e2e-`, `PIPELINE_MODULE=tests.e2e.test_pipelines`), brings up `docker-compose.e2e-infra.yml` (Kafka/ES/mock servers) plus the app, seeds test data, then runs `pytest tests/e2e/`. So changes to packaging, the CLI scaffolding, Dockerfiles, or compose files are all exercised by the E2E run, and a stale build will mask source edits — always rebuild.

**E2E only covers local mode.** The scaffold it runs (`reflowfy init`) sets `EXECUTION_MODE: local`, `KAFKA_BOOTSTRAP_SERVERS: 'ignored:9092'`, and defines **no worker service** — so every E2E exercises `LocalDispatcher`, and the production path (manager → Kafka → `KafkaJobConsumer` → worker) has unit coverage only (`tests/unit/test_define_jobs_worker_path.py`, `test_executor_worker_sourcing.py`). To exercise it, copy the ready-made `scripts/e2e-distributed.override.yml` into `e2e_workspace/docker-compose.override.yml` (it flips `reflow-manager` to `EXECUTION_MODE: distributed` and adds a `worker` from `Dockerfile.worker`), then:

```bash
./scripts/run_e2e_tests.sh --test-file tests/e2e/test_typed_params.py --keep-docker
cp scripts/e2e-distributed.override.yml e2e_workspace/docker-compose.override.yml
cd e2e_workspace && REFLOWFY_BASE_IMAGE=reflowfy-base:local docker compose up -d --build worker reflow-manager
cd .. && uv run pytest tests/e2e/test_typed_params.py   # now runs over Kafka
```

Note `docker compose up` reuses a stale `e2e_workspace-worker` image, so `--build` matters, and the override must not be in place during the script's own run or it will silently switch that run to distributed too.

**Behind a TLS-intercepting proxy / without ghcr.io or Docker Hub**, `E2E_PYTHON_IMAGE` and `E2E_UV_IMAGE` replace `Dockerfile.base`'s `FROM` images (e.g. a `python:3.12-slim` that trusts the proxy CA); unset, nothing changes. BuildKit prefers a registry's copy of a public tag over a local image of the same name, so give a local replacement its own name (`local/python-ca:3.12-slim`). The base image is Python 3.12: 3.11 drops a trace "call" event when a coroutine resumes after an inner one caught what was thrown in (every anyio cancellation), and coverage in the e2e containers then lost the rest of the thread.

### Agent context (skill, AGENTS.md, the reflowfy-docs MCP server)

Coding agents read the documentation **only from the reflowfy-docs server** (github.com/AndreyFil-NiceMan/reflowfy-docs: the docs site's image, which serves the site and an MCP server at `/mcp` with `list_pages` / `get_page` / `search_docs`). The package holds no pages: `reflowfy/agent/content/` is `SKILL.md` and `AGENTS.md`, nothing else (the bundle in the wheel, its cache, `reflowfy docs`, `reflowfy mcp` and `scripts/sync_agent_docs.py` were removed on 2026-12-14; those commands now exit 2 like any unknown one). `reflowfy skill install [path] --agent claude|opencode|both --docs-url URL` and `reflowfy init --agent/--docs-url` (agent default `both`, `none` skips) write `AGENTS.md`, `CLAUDE.md` (`@AGENTS.md`), the skill folder with **only `SKILL.md`** (`.claude/skills/reflowfy/`, which OpenCode v2 reads too, or `.opencode/skills/reflowfy/`) and the `reflowfy-docs` entry (not `memory`: Claude Code reserves it) `<url>/mcp` in `.mcp.json` (`type: http`) and/or `opencode.json` (`type: remote`). The address is `--docs-url`, else `REFLOWFY_DOCS_URL` (`agent.resolve_docs_url`; a trailing `/mcp` is dropped). There is no default address (each OpenShift deployment has its own Route): with none, no entry is written, the command prints how to add one, and `init` still succeeds. The skill folder is rewritten on every install and anything in it this version does not ship is removed (the old `docs/` and `references/`); `AGENTS.md`/`CLAUDE.md` and an existing MCP entry only when missing (`--force`, which also replaces an old `reflowfy mcp` entry); a config that is not JSON is left alone and reported. Log `agent_context_installed` carries `docs_mcp` (true only when every config the install touched now holds this server's entry: false with no address, a kept entry or an unreadable config) and the file counts. `SKILL.md` frontmatter stays `name` + `description`; it routes to pages by id and tells the agent, when the MCP tools are missing, to ask the user to run `skill install --docs-url`. **Changing the framework's public surface means updating the docs site**: reflowfy-docs checks its pages' Python blocks and that `SKILL.md` routes only to real pages against the installed reflowfy (its `agent/tests`); here `tests/unit/test_agent_context.py` checks only `SKILL.md`/`AGENTS.md` (frontmatter, version, imports, MCP-only wording) and install. Tests: that file and `tests/cli/test_agent_context.py`. Map: `docs/features/agent-docs-bundle.toml`. Spec: reflowfy-docs `docs/superpowers/specs/2026-12-14-docs-mcp-server.md`.

## graphify knowledge graph

A graphify graph exists at `graphify-out/`. Per `AGENTS.md`: for architecture / cross-module "how does X relate to Y" questions, prefer `graphify query "..."`, `graphify path "A" "B"`, or `graphify explain "..."` over grep, and read `graphify-out/GRAPH_REPORT.md` first. After modifying code in a session, run `graphify update .` to keep it current (AST-only, no API cost).
