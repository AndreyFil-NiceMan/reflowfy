---
paths:
  - "tests/e2e/**"
  - "tests/e2e_distributed/**"
  - "scripts/*e2e*"
  - "Dockerfile.base"
  - "docker-compose*.yml"
---

# The end-to-end and distributed tests

## Commands

```bash
# E2E tests (build wheel, spin up full Docker stack, run, teardown)
./scripts/run_e2e_tests.sh                 # all suites
./scripts/run_e2e_tests.sh sources         # sources | destinations | dx | schedule | cli
                                           # (cli = tests/e2e/cli: `reflowfy test` against the
                                           # real services, `build`, `run -d`)
./scripts/run_e2e_tests.sh --keep-docker   # leave Docker up after tests
./scripts/run_e2e_tests.sh --test-file tests/e2e/test_dlq.py
                                           # prints per-step timings at the end;
                                           # E2E_TIMINGS_FILE=<path> appends them as TSV

# E2E dev stack: stays up between runs, for the edit-and-rerun loop. Runs the repo's
# reflowfy/ and tests/ by bind mount on a dependency-only image (rebuilt only when
# uv.lock changes); each `test` resets Postgres, Kafka topics, ES indices and the mocks.
# Skips what only the full run tests (wheel, scaffolded Dockerfiles, image builds),
# so the e2e gate keeps using run_e2e_tests.sh. Shares e2e_workspace/,
# the container names and the lock with it (one lock per machine, ~/.cache/reflowfy/e2e.lock:
# a run in another checkout waits for this one). Shared steps: scripts/e2e_lib.sh.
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
```

## E2E test mechanics

**Images.** `Dockerfile.base` puts reflowfy + deps in `/opt/venv` and ships uv; the scaffolded
service Dockerfiles (`reflowfy/templates/Dockerfile.*`) are uv-only — no `requirements.txt` — and
run `uv sync --locked --no-dev --no-install-project --no-install-package reflowfy --inexact` against
the user project's `pyproject.toml`/`uv.lock` (scaffolded by `reflowfy init`, which runs `uv lock`),
before `COPY src/`, then `USER 10001` (GID 0, for OpenShift). The base image, not the lock, decides
the reflowfy version. `reflowfy build` / `run --build` refuse to start without both files
(`cli/utils.check_uv_project`).

`scripts/run_e2e_tests.sh` does **not** test the source tree in place. It builds a wheel, runs
`reflowfy init --no-lock` into a throwaway `e2e_workspace/`, unpins reflowfy in its `pyproject.toml`
and runs `uv lock`, bakes the local wheel into a `reflowfy-base:local` image, rewrites
`docker-compose.yml` (E2E ports 5433/8002/8003, container prefix `reflofy-e2e-`,
`PIPELINE_MODULE=tests.e2e.test_pipelines`), brings up `docker-compose.e2e-infra.yml` (Kafka/ES/mock
servers) plus the app, seeds test data, then runs `pytest tests/e2e/`. So changes to packaging, the
CLI scaffolding, Dockerfiles, or compose files are all exercised by the E2E run, and a stale build
will mask source edits — always rebuild.

**E2E only covers local mode.** The scaffold it runs (`reflowfy init`) sets `EXECUTION_MODE: local`,
`KAFKA_BOOTSTRAP_SERVERS: 'ignored:9092'`, and defines **no worker service** — so every E2E
exercises `LocalDispatcher`, and the production path (manager → Kafka → `KafkaJobConsumer` → worker)
has unit coverage only (`tests/unit/test_define_jobs_worker_path.py`,
`test_executor_worker_sourcing.py`). To exercise it, copy the ready-made
`scripts/e2e-distributed.override.yml` into `e2e_workspace/docker-compose.override.yml` (it flips
`reflow-manager` to `EXECUTION_MODE: distributed` and adds a `worker` from `Dockerfile.worker`),
then:

```bash
./scripts/run_e2e_tests.sh --test-file tests/e2e/test_typed_params.py --keep-docker
cp scripts/e2e-distributed.override.yml e2e_workspace/docker-compose.override.yml
cd e2e_workspace && REFLOWFY_BASE_IMAGE=reflowfy-base:local docker compose up -d --build worker reflow-manager
cd .. && uv run pytest tests/e2e/test_typed_params.py   # now runs over Kafka
```

Note `docker compose up` reuses a stale `e2e_workspace-worker` image, so `--build` matters, and the
override must not be in place during the script's own run or it will silently switch that run to
distributed too.

**Behind a TLS-intercepting proxy / without ghcr.io or Docker Hub**, `E2E_PYTHON_IMAGE` and
`E2E_UV_IMAGE` replace `Dockerfile.base`'s `FROM` images (e.g. a `python:3.12-slim` that trusts the
proxy CA); unset, nothing changes. BuildKit prefers a registry's copy of a public tag over a local
image of the same name, so give a local replacement its own name (`local/python-ca:3.12-slim`). The
base image is Python 3.12: 3.11 drops a trace "call" event when a coroutine resumes after an inner
one caught what was thrown in (every anyio cancellation), and coverage in the e2e containers then
lost the rest of the thread.

## Distributed E2E suite

`tests/e2e_distributed/` tests AbstractPipeline and PushPipeline over **Kafka and real workers**
against a deployment you point it at (see its README); `tests/e2e` below only covers local mode.
Pipelines write to a sink that keeps a delivery ledger, and each test asserts every record arrived
exactly once. It skips as a whole when no deployment is reachable. `pytest -m chaos` kills pods and
needs `E2E_DIST_KILL_WORKER_CMD` / `E2E_DIST_RESTART_MANAGER_CMD`.

**Running it on the local Docker stack** (no cluster needed): after `./scripts/run_e2e_tests.sh --keep-docker`,
copy `tests/e2e_distributed/pipelines/dist_*.py` into
`e2e_workspace/tests/e2e/test_pipelines/`, bring the stack up with `-f docker-compose.yml -f
../scripts/e2e-distributed.override.yml -f ../scripts/e2e-distributed-sink.override.yml up -d --build
worker reflow-manager api e2e-sink`, and run with
`E2E_DIST_MANAGER_URL=http://localhost:8002 E2E_DIST_SINK_URL=http://localhost:8090`. Elasticsearch
tests: index `docs` with `seq` 1..20000 into `localhost:9201`, then `E2E_DIST_ES=1
E2E_DIST_ES_INTERNAL_URL=http://reflofy-e2e-elasticsearch:9200`. Chaos:
`E2E_DIST_KILL_WORKER_CMD='docker restart -t 0 reflofy-e2e-worker'`,
`E2E_DIST_RESTART_MANAGER_CMD='docker restart -t 0 reflofy-e2e-reflow-manager'`. The sink is mounted
from `e2e_workspace/tests`, so copy an edited `sink/server.py` there and restart it.
`scripts/seed_es_docs.py` seeds the `docs` index. No CI workflow runs the E2E, distributed or chaos
suites: run them by hand or through the feature gates. The framework-gaps features (custom source
with `secret()`, transformation options/`should_apply_transformation`/`on_error`/the one-record
contract, `fan_out`, multicast, `JobRetryConfig`, 404 not retried, hooks, chaining,
`define_rate_limit`) are `test_framework_gaps.py` there and in `tests/e2e`; the latter also runs
over Kafka with `scripts/e2e-distributed.override.yml`.
