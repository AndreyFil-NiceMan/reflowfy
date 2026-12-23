# Distributed E2E suite

End-to-end tests for **AbstractPipeline** and **PushPipeline** against a Reflowfy deployment in
**distributed mode** — manager, Kafka, a pool of real workers, Postgres. `tests/e2e` only covers local
mode (in-process dispatch, no worker), so the production path
(manager → Kafka → `KafkaJobConsumer` → worker → destination) was covered by unit tests alone.

Delivery is verified **from outside**: pipelines write to a small *sink* that keeps a ledger, and each
test asserts that every expected record arrived exactly once. "The execution completed" is never taken as
proof that the data arrived.

## What is here

| Path | What |
|---|---|
| `pipelines/dist_pipelines.py` | The pipelines under test. Self-contained: they generate their own records (no external data) |
| `pipelines/dist_gaps_pipelines.py`, `test_framework_gaps.py` | A user source rebuilt on workers with a `secret()`, transformation options / `should_apply_transformation` / `on_error="skip"` / the one-record contract, `fan_out` with an optional destination, a list from `define_destination`, `@destination(per_record=True)` multicast, `JobRetryConfig`, a 404 not retried, lifecycle hooks, `run_pipeline` chaining, `define_rate_limit` |
| `pipelines/dist_authoring_pipelines.py`, `test_authoring.py` | The authoring API changed after 1.1.6: bare `@transformation` steps named after the function, `per_record=True` on a plain `def` (`None` / list / `SkipRecord` / `on_error="skip"`), a bare `@destination(per_record=True)`, `SkipRecord` before `SkipJob` reported on the job, `callback_url` ignored |
| `sink/server.py` | Stdlib-only HTTP server: delivery ledger, failure injection, and a mock users API |
| `sink/deploy.sh`, `sink/k8s.yaml` | Deploy the sink next to Reflowfy (OpenShift / Kubernetes) |
| `sync_pipelines.sh` | Copy the pipelines into a project so the next image build includes them |
| `conftest.py`, `helpers.py` | Fixtures and clients; the environment variables are documented in `conftest.py` |
| `test_abstract_pipelines.py` | Delivery, job outcomes, retry-failed, dedup, rate limit, pause/resume, concurrency, API behaviour, Elasticsearch, chaos |
| `test_push_pipelines.py` | One job per ID, `records_per_job`, fan-out via `define_jobs`, odd IDs, the API source with injected failures, chaos |
| `test_destination_concurrency.py` | Per-record `api_destination` (`per_record=True`): one request per record with the id filled into the URL, `body_field`, the `concurrency` cap per job (counted by the sink), a failed record failing its job, retry-failed |
| `pipelines/dist_start_pipelines.py`, `test_start_pipelines.py` | `start_pipeline` and `pipeline_destination` (alone and in a list): every parent job starts one `PushPipeline` child with its records, the parent's params not passed on, a failed parent job starts nothing, `child_pipelines` in the parent's stats; chaos: a killed worker and a restarted manager start each child once |
| `pipelines/dist_schedule_pipelines.py`, `test_schedules.py` | Pausing a cron schedule: a paused `dist_scheduled` (every minute) does not fire, a manual run still delivers through the workers, a resumed one fires again at its next cron time. `E2E_DIST_API_URL` sends pause/resume through the public API; `E2E_DIST_SCHEDULER_POLL_SECONDS` (30) is the deployment's scheduler poll; `E2E_DIST_DATABASE_URL` (optional, the deployment's Postgres as the test host reaches it) makes the schedule due instead of waiting for its cron minute. The test leaves the schedule paused |
| `pipelines/dist_send_safety_pipelines.py`, `test_send_safety.py` | Sends that go wrong on a worker: a 200 whose body is cut off or never ends is written once, one-off errors of many records are retried on their own, no cookie goes from one record to the next, a record that cannot be sent stops the job before any is |
| `test_async_pipelines.py` | Async per-record transformations: delivery, the concurrency cap per job (counted by the sink), 404/5xx per record, retry-failed, a long async step that must not get the worker evicted, chaos |

Pipelines: `dist_abstract`, `dist_abstract_es`, `dist_async`, `dist_per_record`, `dist_ids_b1`, `dist_ids_b7`, `dist_ids_b100`,
`dist_ids_fanout`, `dist_ids_api`, `dist_ids_api_batch`, `dist_authoring`, `dist_start_parent`, `dist_start_child`, `dist_scheduled`.

## Running it

1. Build the pipelines into the images of a distributed deployment and deploy it:
   ```bash
   tests/e2e_distributed/sync_pipelines.sh /path/to/project      # copies dist_*.py
   reflowfy build ... && reflowfy deploy ...                      # or your own build/deploy
   ```
2. Deploy the sink in the same namespace and reach it, and the manager, from the test runner:
   ```bash
   IMAGE=<any image with python, e.g. the worker image> tests/e2e_distributed/sink/deploy.sh
   oc port-forward svc/e2e-sink 8090:8080 &
   oc port-forward svc/<release>-reflow-manager 8001:8001 &
   ```
3. Run:
   ```bash
   export E2E_DIST_MANAGER_URL=http://localhost:8001 E2E_DIST_SINK_URL=http://localhost:8090
   export E2E_DIST_API_URL=http://localhost:8000                      # default: the local Docker stack's, :8003
   uv run pytest tests/e2e_distributed -m "not chaos"                 # everything that is safe
   uv run pytest tests/e2e_distributed/test_abstract_pipelines.py &   # the two modules are independent:
   uv run pytest tests/e2e_distributed/test_push_pipelines.py     # run them side by side
   ```
   Without a reachable deployment the whole suite **skips**, saying why, so `pytest tests/` stays green.

**Elasticsearch tests** (`needs_es`): `export E2E_DIST_ES=1` with an index `docs` holding documents
`seq = 1..N` (N ≥ 20000) reachable from the workers at `E2E_DIST_ES_INTERNAL_URL`
(`python scripts/seed_es_docs.py --url <es as you see it>` creates it).

**Chaos tests** (`chaos`) kill pods, so run them on their own, not beside other tests. They need to be told how:
```bash
export E2E_DIST_KILL_WORKER_CMD='oc delete pod -l app.kubernetes.io/component=worker --grace-period=0 --force --wait=false | head -1'
export E2E_DIST_RESTART_MANAGER_CMD='oc delete pod -l app.kubernetes.io/component=reflow-manager --grace-period=0 --force'
export E2E_DIST_SIGTERM_MANAGER_CMD='oc delete pod -l app.kubernetes.io/component=reflow-manager'  # SIGTERM, as a rollout
uv run pytest tests/e2e_distributed -m chaos
```

## How the tests are written

- Each test gets its own **channel** (a unique `run` key), so tests never see each other's records and can
  run in parallel. Delivery goes to `<sink>/ingest/<channel>`; the sink's `GET /ids/<channel>` is the ledger.
- Failure is injected, not hoped for: the sink can answer 500 for the next N requests or lose acknowledgements,
  the mock API can fail chosen IDs (`status_by_id`, `fail_first`, `missing_ids`), and pipeline switches
  (`fail_jobs`, `skip_jobs`, `fail_while_flag`, `slow_s`, `plan_delay_s`) make jobs misbehave on demand.
  `fail_while_flag` is how a test makes a failure that it later "fixes" before `retry-failed`.
- Tests marked `characterization` **pin current behaviour that may deserve a second look**. They say so in
  their docstring; change them deliberately if the behaviour changes.
