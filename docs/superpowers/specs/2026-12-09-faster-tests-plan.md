# Faster unit and E2E test runs — plan

Status (2026-12-09): Phase 0 (E2E step timings) and Phase 1 (`scripts/e2e_dev.sh`)
written; not yet run against a Docker daemon. See "Implementation notes" at the end
for where they differ from the plan below.

## Goal

Cut the time from "I changed code under `reflowfy/`" to "I know whether the E2E
tests still pass", without lowering what CI, the nightly workflow and the `e2e`
feature gate verify.

The core idea: keep the infrastructure up between runs, rebuild only what
changed (and usually nothing — mount the code instead), and reset *state*
instead of restarting *containers*.

## Where the time goes today

`scripts/run_e2e_tests.sh` starts from zero on every run:

| Step | What it does | Needed every run? |
|---|---|---|
| Build wheel | `python -m build`, after wiping `dist/` and `build/` | Only to test packaging |
| Reinstall host venv | `uv pip install --force-reinstall <wheel>`, then `uv sync --all-extras` at exit to undo it | No |
| Scaffold workspace | `rm -rf e2e_workspace`, `reflowfy init`, `uv lock`, a series of `sed` edits | Only when templates change |
| Base image | Dependency layer cached (good); wheel layer new every run | Dependency layer: only when `uv.lock` changes |
| Service images | `docker compose build` (3 images; `COPY src/`, `COPY tests/` change every run) | No, if code is mounted |
| Infrastructure | `down` + `up` of ZooKeeper, Kafka, Elasticsearch, two mock servers; waits up to 120 s for Kafka, 90 s for ES | No |
| App state | `down -v` drops the Postgres volume | A reset is needed, a new volume is not |
| Topics | Created with `--if-not-exists` | Must be emptied when Kafka is reused (see below) |
| Seed data | SQL and ES seed scripts (both drop and recreate already) | Yes, cheap |

**Step 0 of the plan is to measure this** (wrap each step in a timer, one cold and
one warm run) so the phases below are prioritised by real numbers, not guesses.

## What the best practice says

1. **Long-lived dependencies for the local loop, fresh ones in CI.** Testcontainers'
   "reusable containers" is the reference pattern: containers that are not stopped
   after the suite and are picked up again next time. Its own docs and issue tracker
   say it is meant for local TDD-style loops, not CI, and that you need an easy way
   to throw everything away when the configuration changes.
   → A fast mode for developers; the full run stays for CI, nightly and the gate.
2. **Isolate by data, not by restart.** Spring Kafka's testing guide: use a different
   topic per test to prevent cross-talk; restarting Kafka to reset it works but is
   the expensive option. For Postgres, TRUNCATE/DROP SCHEMA is fine for a small
   database; template databases (`CREATE DATABASE … TEMPLATE …`, tens of ms) are the
   tool once you need per-test isolation or parallel tests.
3. **Don't rebuild images to change code during development.** Docker's own answer is
   a bind mount or Compose Watch (`develop.watch` with `sync` / `sync+restart` for
   source and `rebuild` for dependency manifests, Compose ≥ 2.23).
4. **Order Dockerfile layers by how often they change, and cache the package
   manager.** uv's Docker guide: dependency files first (`uv sync --locked
   --no-install-project`) with a `--mount=type=cache,target=/root/.cache/uv` and
   `UV_LINK_MODE=copy`, then the source. `Dockerfile.base` and the service templates
   already do this.
5. **Persist the layer cache in CI.** On a fresh runner the local layer cache is
   empty. BuildKit's `type=gha` cache backend (`cache-from: type=gha`,
   `cache-to: type=gha,mode=max`) via `docker/build-push-action` or `docker buildx
   bake`, then `docker compose up --no-build`. Limit: 10 GB of Actions cache per repo,
   and the cache API is rate-limited.
6. **Start what you need faster.** Single-node KRaft Kafka needs no ZooKeeper, and the
   Kafka native image (GraalVM) starts in well under a second in Confluent's own
   benchmark vs a few seconds on the JVM image.

## Plan

### Phase 0 — measure (½ day)

- Add `SECONDS`-based timing around each step of `run_e2e_tests.sh` and print a
  summary at the end. Keep it permanently: it shows regressions.
- Unit suite: `pytest tests/unit --durations=30` to find the slowest tests, and one
  run with `-n auto` to see whether `pytest-xdist` (already a dev dependency, already
  used by `tests/cli`) is safe and how much it gives.

### Phase 1 — a persistent dev stack: `scripts/e2e_dev.sh` (main win)

A second script next to `run_e2e_tests.sh`, which is left unchanged.

```
scripts/e2e_dev.sh up        # once: build deps image if needed, scaffold, start everything
scripts/e2e_dev.sh test [pytest args]   # reload code, reset state, run tests
scripts/e2e_dev.sh reset     # state only
scripts/e2e_dev.sh down      # remove everything, volumes included
```

1. **Dependency-only base image, tagged by content.**
   `reflowfy-base:deps-<sha256(uv.lock + Dockerfile.base)[:12]>`, built from the
   `uv export` requirements the script already produces, *without* the reflowfy wheel.
   `up` builds it only when no image with that tag exists. Mock servers use it as now.
2. **Code by bind mount, not by image.** A compose override mounts, read-only:
   - repo `reflowfy/` → `/opt/reflowfy-src/reflowfy`
   - repo `tests/` → `/app/tests` (pipelines come from `tests.e2e.test_pipelines`,
     the module `PIPELINE_MODULE` already points at)

   with `PYTHONPATH=/opt/reflowfy-src:/app/src:/app`, so the checkout shadows
   anything in site-packages. `test` then only runs
   `docker compose restart reflow-manager api` (seconds). Later, optionally,
   `develop.watch` with `sync+restart` does that on save.
3. **Host side uses the checkout.** No wheel build, no `--force-reinstall`, no
   `restore_dev_env` re-sync: `uv run pytest` against the editable install.
4. **Workspace kept.** `e2e_workspace-dev/` (a separate directory, so the full run's
   `rm -rf e2e_workspace` and lock file never touch it) is scaffolded on `up`, and
   again only when a hash of `reflowfy/templates/` changes.
5. **Infrastructure kept up.** `test` checks health (ES `_cluster/health`, Kafka
   `kafka-topics --list`, mock `/health`) and only starts what is down.
6. **State reset in `test`/`reset`, all scripted, target ≤ 10 s:**
   - Postgres: stop `reflow-manager` and `api`, `DROP SCHEMA public CASCADE; CREATE
     SCHEMA public;`, start them (startup runs the migrations). This replaces
     `down -v`, which exists because a reused database made the manager resume old
     executions into the new run's sinks.
   - Kafka: delete and recreate the E2E topics (one `docker exec`, in parallel, as the
     script already does for creation), plus `reflow.jobs`. Required, not optional:
     the Kafka tests read from `earliest` with a fresh consumer group, so on a reused
     broker they would also see earlier runs' messages.
   - Mock servers: `docker restart` the two containers (their data is in memory; only
     one has `/reset`).
   - Seed SQL and ES (scripts already drop and recreate).
   - ES log indices from the observability suite: leave them (tests filter by
     execution id — verify in Phase 1), or delete `reflowfy-logs-*` on `reset`.
7. **Coverage** (`E2E_COVERAGE_DIR`) supported the same way as today, so the fast
   mode can also answer "is my changed line reached in the services?".

**Expected effect:** a warm `test` run costs the tests plus a reset and two service
restarts. To be confirmed by Phase 0/1 numbers.

**What fast mode does not test:** the wheel, `reflowfy init`, the scaffolded
Dockerfiles, `uv sync --locked` in the images. That is why CI, nightly and
`scripts/feature_gate.py run e2e` keep using the full `run_e2e_tests.sh`. Before
finishing a feature, run the full one once.

### Phase 2 — make the full run faster too

- **Skip the host reinstall** in the full run as well: the host-side tests can run
  from the checkout; only the images need the wheel. Removes the `--force-reinstall`
  and the `uv sync` at exit. (Check `tests/e2e/cli`, which runs the `reflowfy`
  command and may rely on the installed wheel.)
- **Wait with `docker compose up --wait`** on healthchecks instead of hand-written
  polling loops where a healthcheck exists.
- **KRaft Kafka without ZooKeeper** in `docker-compose.e2e-infra.yml` (one container
  fewer, faster start). Must keep the SASL listener the host tests use. Consider the
  native Kafka image for tests.
- **Elasticsearch settings for tests**: `discovery.type=single-node`, a small heap,
  security off (check what is set now).

### Phase 3 — CI caching (nightly)

- Build `reflowfy-base` and the service images with `docker/build-push-action` or
  `docker buildx bake` using `cache-from: type=gha` / `cache-to: type=gha,mode=max`,
  then `docker compose up --no-build`. The `uv.lock` dependency layer is the one
  worth caching; the wheel layer changes every run anyway.
- Cache uv's download cache (`astral-sh/setup-uv` with caching, or `actions/cache` on
  `~/.cache/uv`) for the host venv.
- Pin infrastructure images by digest so cached pulls stay valid.

### Phase 4 — parallelism (only after Phases 1–3, and only if measured worth it)

- **Unit tests:** `pytest -n auto` locally and in CI if Phase 0 shows it is safe.
  Watch for module-level state: the pipeline registry singleton, the lifecycle
  listener uninstall in `tests/unit/conftest.py`, and coverage (`pytest-cov` supports
  xdist).
- **E2E:** not safe today — tests share mock-server counters and the one manager.
  Prerequisites would be per-test isolation (unique topic, mock "run" ids as some
  tests already use, e.g. `/items/<run>/<id>`), then `-n 2..4` with `--dist loadfile`.
  The Postgres template-database pattern only matters at that point.

## Risks

- **Stale state leaking between runs** — the main risk of reuse. Mitigations: the
  reset is mandatory in `test`, `down` removes everything, and the full run remains
  the source of truth.
- **Fast mode drifting from the full run** (different compose edits). Mitigation:
  move the compose/Dockerfile `sed` edits from `run_e2e_tests.sh` into one shared
  shell function both scripts call.
- **Bind mount ownership**: services run as UID 10001; a read-only mount of a
  world-readable checkout is enough. `.pyc` writes are already off
  (`PYTHONDONTWRITEBYTECODE=1`).
- **Docker Desktop / WSL file sharing** is slow for bind mounts and Compose Watch has
  known recursion issues on WSL; Linux hosts are unaffected.

## Scope and gates

All changes are under `scripts/`, `.github/workflows/` and possibly
`docker-compose.e2e-infra.yml` and test fixtures — nothing under `reflowfy/`,
`reflowfy_pytest/` or `pipelines/`, so the feature-gate coverage map does not apply.
Gate files are not touched.

## Sources

- Testcontainers reusable containers: https://java.testcontainers.org/features/reuse ,
  https://github.com/testcontainers/testcontainers-java/issues/5364 ,
  https://rieckpil.de/reuse-containers-with-testcontainers-for-fast-integration-tests/
- Compose Watch: https://docs.docker.com/compose/how-tos/file-watch/ ,
  https://docs.docker.com/reference/compose-file/develop.md
- BuildKit GHA cache: https://docs.docker.com/build/ci/github-actions/cache/ ,
  https://docs.docker.com/build/cache/backends/gha/
- uv in Docker: https://docs-next.astral.sh/uv/guides/integration/docker ,
  https://hynek.me/articles/docker-uv/
- Postgres test isolation: https://eradman.com/posts/database-test-isolation.html ,
  https://github.com/allaboutapps/integresql ,
  https://carbonhealth.com/blog-post/cleaning-postgresql-db-between-integration-tests-efficiently
- Kafka test isolation and startup: https://docs.spring.io/spring-kafka/reference/testing.html ,
  https://dzone.com/articles/isolation-in-testing-with-kafka ,
  https://developer.confluent.io/confluent-tutorials/kafka-native-testcontainers/kafka/

## Implementation notes (Phases 0 and 1)

- **Shared steps** moved to `scripts/e2e_lib.sh`, sourced by both runners: the venv
  pins, logging, the Docker preflight, the waits, the Kafka topics, `reflowfy init`
  plus every workspace edit (`scaffold_workspace` / `configure_workspace`), seeding,
  the host test environment and the suite names. `run_e2e_tests.sh` behaves as
  before, with two small changes: the preflight now fails at once when the daemon
  is unreachable (it used to fail later, in the first `docker build`), and every
  suite gets `-ra`.
- **Timings:** `timer_start "<step>"` in both runners, a table at exit (from the EXIT
  trap, so a failed run reports too), and `E2E_TIMINGS_FILE=<path>` appends
  `timestamp, runner, git rev, step, seconds` lines for comparing runs.
- **One workspace, not a separate `e2e_workspace-dev/`:** `tests/e2e/cli` hardcodes
  `e2e_workspace`, and the container names, ports and network are shared anyway, so
  the two runners could not be up at once. They share the lock instead. The workspace
  carries `.e2e-stamp` (a hash of `reflowfy/templates/` and `e2e_lib.sh`); the dev
  stack re-scaffolds when it differs.
- **Dev compose overrides** (`docker-compose.dev.yml`, `docker-compose.dev-infra.yml`,
  written into the workspace on every `up`): the manager, the API and both mocks run
  `reflowfy-base:deps-<hash>` (hash of `uv.lock`, `Dockerfile.base`, the
  `E2E_*_IMAGE` values and a recipe version); `reflowfy/` mounted at
  `/opt/reflowfy-src` first on `PYTHONPATH`, `tests/` and the workspace `src/`
  mounted read-only; healthchecks every 2 s instead of 10–30 s. pgAdmin is not
  started.
- **Runs as root** in the dev stack (the images run as UID 10001): a bind mount is
  only readable by 10001 if the checkout is world-readable, which depends on the
  developer's umask. The full run keeps checking the non-root user.
- **Not in fast mode:** `E2E_COVERAGE_DIR` (paths in the containers differ from the
  host's; needs a `[paths]` mapping), and the two `tests/e2e/cli` tests that run
  `reflowfy build` / `reflowfy run -d` on the workspace (deselected: they test the
  image builds this mode skips, and `run -d` would replace the dev containers).
- **Reset order:** stop manager + API → drop/recreate schema `public` → delete every
  non-internal Kafka topic, wait until gone (30 s cap), recreate the E2E topics →
  delete every non-system ES index by name → restart the mocks → start manager + API
  (`--no-deps`; startup recreates the tables) → wait for `/health` → seed.
- **Verified here without Docker:** `bash -n` and shellcheck (clean on the new files);
  `docker compose config` on the merged dev files; `scaffold_workspace` and the
  overrides in a scratch directory; the Kafka reset script against a fake
  `kafka-topics` (topics deleted; a topic that never goes fails after 30 s); the full
  runner end to end with `--no-docker` (wheel, scaffold, `uv lock`, cleanup, timings,
  exit code passed through). **Not verified:** anything that needs a daemon — the
  first `e2e_dev.sh up` / `test` on a real machine is the real test.

## Phase 0 numbers: unit tests (measured 2026-12-09, 4 cores)

| Run | Wall time | Result |
|---|---|---|
| `pytest tests/unit -p no:randomly` (serial) | 72 s | 2702 passed, 5 skipped |
| `pytest tests/unit -n auto` | 30 s | 2702 passed, 5 skipped |

- The suite passes under xdist as it is, ~2.4× faster on 4 cores. CI already
  installs `pytest-xdist` (it runs `tests/cli -n auto`); the unit step does not
  use it yet. Still to check before switching CI: `--cov` under `-n auto` gives
  the same total (pytest-cov combines worker data), and a few repeated runs stay
  green (order-dependent state shows up only sometimes).
- No single test dominates: the slowest is 5.5 s
  (`test_testing_pytest_plugin.py::test_a_recorded_fixture_is_a_test`, scaffolds a
  project and runs pytest in it). Several take exactly 1.00 s or 2.00 s
  (`test_observability.py::test_build_client_selects_auth`,
  `test_tls_verification_off_by_default`, `test_http_url_omits_tls_kwargs`,
  `test_close_is_registered_to_run_at_exit`,
  `test_destination_base_and_api.py::test_api_health_head_ok_and_5xx`, …): that is a
  real wait (a flush interval, `health_retry_delay`) that a test could patch to 0.
  Worth ~10 s serial; small next to xdist.

## Results (2026-12-09 night, 4-core sandbox, measured)

### What was slow, and why

| Where | Before | After | Cause and fix |
|---|---|---|---|
| Four E2E tests (schedule pause, scheduler auto-fire/advance, multi-schedule, manager crash recovery) | 336 s | ~39 s | The schedule tests waited for real cron minutes; they now make the row due (`next_run_at` in the past, `_make_due` in `test_schedule.py`). The crash test ran 30 jobs/min; it runs 120/min and asserts the restart still lands mid-run. |
| Kafka start (both runners, nightly) | ~40 s fresh, 49.6 s on a restart | a few s fresh, 26.5 s on a restart | `/etc/confluent/docker/ensure` runs `cub zk-ready`, which cannot connect with SASL on and waited out its 40 s timeout every start. Dropped it; the compose command now waits for the previous broker's ZooKeeper registration instead (what the 40 s was covering by accident: without it a restarted broker exits with `NodeExists`). |
| Kafka topic reset / create | 11.3 s | ~1 s | `kafka-topics` JVM per call → aiokafka admin client (`scripts/e2e_kafka.py`). |
| Dev-stack reset between runs | ~35 s | ~15 s | containers stopped/started directly (`docker stop -t 1`), Postgres schema drop, Kafka through the admin API. |
| API (and manager) start with `LOG_DESTINATION=elastic` | +5 s | — (patch, not applied) | uvicorn's `dictConfig` closes `ElasticLogHandler` while holding logging's module lock; `close()` joins the shipper, which needs that lock mid-bulk. Ready patch with tests: `patches/2026-12-09-elastic-handler-close-deadlock.patch` (a `reflowfy/` change: needs the feature gates). |

### Runs

| Run | Wall time | Result |
|---|---|---|
| `run_e2e_tests.sh` before (baseline) | 667 s (tests 571 s) | 371 passed |
| `run_e2e_tests.sh` after (all of the above but the log patch) | **298 s** (tests 248 s; Kafka wait 38.8 → 2.2 s, topics 5.6 → 1.0 s) | 371 passed |
| `e2e_dev.sh up`, cold, fresh workspace | 59.7 s → 22.6 s | — |
| `e2e_dev.sh test` (whole local suite), before the test fixes | 578 s | 369 passed, 2 deselected |
| `e2e_dev.sh test dist` (distributed, no chaos) | 850 s (tests 828 s, setup ~22 s, no image build) | 113 passed |
| Unit, serial / `-n auto` / `-n 3 --cov` | 72 s / 30 s / 44 s | 2702 passed; coverage 99.71% under xdist |

Slowest distributed tests (all inherent waits on one worker or on cron/pause windows):
`test_many_tiny_jobs` 89 s (1500 jobs, one worker), `test_a_paused_schedule_stops_cron_runs_only`
63 s (talks to the manager over HTTP only, so the `_make_due` trick needs a DB the suite
does not have), pause/resume tests ~55 s each.

### Left for a person (blocked here)

- **CI unit step:** add `-n auto` to `pytest tests/unit … --cov` in `.github/workflows/tests.yml`
  (coverage verified above). Edits to `.github/workflows/` are blocked for the agent by the
  repo's hook.
- **Image layer cache in the nightly:** `docker/setup-buildx-action` + `cache-from/to: type=gha`
  for `reflowfy-base`. New actions must be pinned by SHA (as the workflow does); the SHAs
  could not be looked up from this session.
- **The log handler patch**, through the feature gates.
- **More workers for `test_many_tiny_jobs`** (or a smaller job count) would cut the largest
  distributed test; it measures dispatch at scale, so that is a judgement call.
