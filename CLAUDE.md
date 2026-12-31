# CLAUDE.md

What every session needs. What only matters for one part of the code is in `.claude/rules/`, one
file per area (see "Where things are"). This file stays under 200 lines: `feature_gate.py check`
counts.

## What this is

Reflowfy is a horizontally scalable data movement and transformation framework. Users write
pipelines that read from **sources** (Elasticsearch, SQL, HTTP APIs, S3), apply
**transformations**, and write to **destinations** (Kafka, RabbitMQ, IBM MQ, HTTP APIs, S3,
console). A run is cut into independent **jobs**, sent over Kafka to a pool of workers;
PostgreSQL holds the state of every run. It is a `pip` package with a CLI (`reflowfy`) that
scaffolds, runs and deploys a user's project, and a web console (`ui/`).

## Commands

The project uses **uv**: prefix Python commands with `uv run`.

```bash
uv sync --all-extras                # pytest is in the `dev` EXTRA: a plain `uv sync` leaves it out
uv run pytest tests/unit/ -n auto   # no services needed; async tests need no decorator
uv run pytest tests/unit/ --cov     # line and branch; fails under 99, as CI does
uv run pytest tests/cli -n auto     # the `reflowfy` command in a scaffolded project; no services
uv run pytest tests/unit/test_api_destination.py::TestPerRecord -v    # one class or test

uv run ruff check reflowfy/ && uv run black reflowfy/     # lines of 100
uv run mypy reflowfy/               # strict, 0 errors, and stays there
uv run pyright                      # strict, 0 errors. Thousands of errors: it did not find the
                                    # venv; pass --pythonpath <repo>/.venv/bin/python

./scripts/e2e_dev.sh up             # Docker stack that stays up, for the edit-and-rerun loop
./scripts/e2e_dev.sh test [suite | pytest args]     # reset, then tests/e2e
./scripts/e2e_dev.sh test dist      # Kafka and six workers; `test chaos` kills things
./scripts/run_e2e_tests.sh          # the full run: wheel, images, stack, tests, teardown

uv run python -m reflowfy.cli.main run --build            # the stack, as a user has it
uv run python -m reflowfy.cli.main test <pipeline>        # one pipeline, no Docker
uv run python -m reflowfy.cli.main validate               # import the project as the services do
scripts/build_ui.sh && uv run python -m build             # the wheel, with the console in it

cd ui && npm ci && npm run lint && npm test && npm run test:e2e:cov        # the web console
```

`redundant-cast` is off in mypy on purpose: mypy and pyright disagree about narrowed `Any`, and
pyright needs the casts. Behind a TLS-intercepting proxy set `E2E_PYTHON_IMAGE` (`rules/e2e.md`).

## How a change is made

`docs/feature-workflow.md` has every stage; hooks enforce it, and
`python3 scripts/feature_gate.py status` prints what this change needs.

- The files a change touches pick its **lane**, and the lane its gates: *none* (Markdown), *small*
  (tests, scripts, a version bump), *console* (`ui/`), *normal* (the framework), *protected*
  (dispatch, claims, leases, parking, duplicate protection, rate limits, the job message, database
  columns, secrets). Only the user picks another.
- **Sort the request first**: `docs/factory/routes.md`. Tell the user the kind in one line; it says what
  must happen before the work starts.
- **A new feature is planned first**: `docs/factory/planning.md`. A plan, three agents that check
  it, then the user approves it. Nothing is built before that.
- **No big pull request.** Work is cut into steps before it is built, each a pull request of about
  400 changed lines at most (tests and docs not counted) that leaves `main` fit to release: "Small
  pull requests" in `docs/feature-workflow.md`.
- A normal or protected change starts with its coverage map, `docs/features/<feature>.toml`: one
  `[[cover]]` per promise, each with **one new test at the cheapest level that shows it, which
  fails on the code before the change**.
- `run fast` runs most gates side by side. Finish only when `verify` passes. An edit makes the
  passed gates stale, but for Markdown outside `reflowfy/` and `tests/`.
- **Decisions the user has already made are in `docs/factory/rulings.md`.** Read it before you ask
  something, and add the answer when they decide. Ask with 2 to 4 choices, what each costs, and
  the one you recommend. Everything else that can be undone: do it, and say so.
- **Always the user's:** merging, releasing, changing behaviour users rely on, deleting data,
  editing the gates (`scripts/feature_gate.py`, `.claude/settings*.json`, `.github/workflows/`).
- Never edit the gates or add skip/xfail/ignore markers to get past them. If a gate cannot run here
  (no Docker), say so plainly.
- Watching the pull request until it merges, and main's checks after it, is part of the work.
- A fault you notice outside the task becomes a GitHub issue; it does not go in this change.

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

Before calling a feature done, ask where it becomes invisible in production, and wire what applies.
`reflowfy/observability/` has all three:

- **Log it**: `get_logger(__name__)`, `logger.info` for a decision a user would ask about ("why did
  nothing arrive?"), `debug` for volume. Never record contents or credentials. The worker's
  `log_context` already binds execution_id, job_id and pipeline_name. An `extra` key must not be
  named after an ECS object (`service`, `host`, `log`, `error`, …).
- **Persist it on the job**: a new terminal outcome or per-job number belongs in `JobStats`
  (`worker/job_stats.py`), the job row's `stats` JSON. A log line is gone once it rotates.
- **Count it**: a new outcome is a label value on `reflowfy_jobs_processed_total`, not a new metric.
  Labels are low-cardinality: never a message, an ID or a record value.

The bar: a new terminal state or silent short-circuit must not look like an ordinary success in
logs, job stats *and* metrics. "Dropping a job" in `rules/transformations.md` is the worked
example. Skip all three only for refactors and internal helpers, and say so. After adding or moving
an event run `scripts/gen_log_events.py` (a unit test fails while `docs/logging.md` is stale).

## Architecture

Three services share one package and one PostgreSQL database. Each finds the user's code when it
starts; they meet only through Postgres and Kafka.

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

**Import direction** (`tests/unit/test_layering.py`, no exceptions): `core` imports no connector or
service; `sources`/`destinations`/`transformations` import no service and not each other; `store`
imports no connector or service; `contracts` imports only `store.states` and `core.run_reason`;
`execution` and `worker` never import `reflow_manager`.

`tests/unit/test_house_rules.py` checks states, clocks, database engines and error texts, and says
what to do instead. **A rule becomes a check there, or a type that makes the mistake impossible,
before it becomes a sentence here.** What only a reader can judge:
- The registry holds **one instance per pipeline**, shared by every run: never store anything of one
  run on it.
- Run user code through `core/async_utils` (`call_hook`, `run_in_thread`), never
  `asyncio.to_thread`.
- Text of an error that goes into a log or a row passes `mask_error_text`: errors quote passwords
  and records. For a route's answer a test checks it.
- A stored row leaves through `public_row`; a new column of user text is `StorableText`.
- A manager route the console needs goes in the API's `FORWARDED`; after changing a model in
  `reflowfy/contracts/` run `scripts/gen_console_types.py`.
- A change to what users see changes the **reflowfy-docs** repository too (the `docs` gate).

## Where things are

`docs/README.md` says which document answers which question; `docs/reference/README.md` is the index
of what Reflowfy does for its users, a small file per area. Read the index, then only what you need.

Claude Code loads a rules file by itself when you **read or edit** a file of its area with its own
tools, not when a shell command does. Before a change made by shell, or a question about an area,
read the file yourself.

| `.claude/rules/` | About |
|---|---|
| `authoring.md` | the pipeline class, registration, typed params and records, checks on authors' mistakes |
| `transformations.md` | decorators, sync/async/per-record steps, dropping records and jobs |
| `push-and-start.md` | `PushPipeline`, the Archaeologist, `start_pipeline` |
| `sources.md` | Elasticsearch windows, SQL binds, custom sources, sources read inside steps |
| `destinations.md` | a destination per record, fan-out, the connection pool |
| `connectors.md` | API, Kafka, IBM MQ, RabbitMQ and S3 destinations |
| `services.md` | what the manager, workers and store are made of; the job message; lifecycle hooks |
| `dispatch.md` | the dispatch loop, claims, leases, redelivery, stopping, crashes while planning |
| `retries.md` | step retries, `job_retry`, `JOB_MAX_ATTEMPTS`, `/retry-failed` |
| `rate-limits.md` | job and record rate, parking, changing a rate mid-run |
| `dedup-and-queues.md` | duplicate protection, the DLQ (not a failure sink), schedules |
| `api-and-console.md` | the API, what the console reads, live updates |
| `security.md` | `secret()`, redaction, the API token |
| `history-and-telemetry.md` | logs, traces, the ClickHouse history, the collector |
| `cli-and-charts.md` | CLI commands, the scaffold, Helm, agent context |
| `testing-kit.md` | `reflowfy.testing`, fixtures, the pytest plugin |
| `e2e.md` | how the Docker, distributed and chaos tests work, and their traps |

Add what a later session needs to the rules file of its area: what the code does not say by itself,
in a few lines. A decision of the user goes in `docs/factory/rulings.md`. How a feature came to be
is in git.

A graphify graph is in `graphify-out/`: for "how does X relate to Y" across modules use
`graphify query "..."` or `graphify path "A" "B"`; run `graphify update .` after changing code.
