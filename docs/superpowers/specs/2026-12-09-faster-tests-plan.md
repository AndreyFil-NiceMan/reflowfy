# Faster unit and E2E test runs — plan

Status: proposal (2026-12-09). Nothing implemented yet.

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
