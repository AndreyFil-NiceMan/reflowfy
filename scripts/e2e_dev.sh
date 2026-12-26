#!/bin/bash
# ==============================================================================
# E2E dev stack: a stack that stays up between test runs.
#
# scripts/run_e2e_tests.sh starts from zero every time (wheel, scaffold, images,
# Kafka, Elasticsearch). This script keeps all of that and, per run, only resets the
# state and restarts the two app services, which run the repo's code by bind mount:
#
#   ./scripts/e2e_dev.sh up [--distributed|--local]
#                                       # start / bring up to date (idempotent). The
#                                       # mode is remembered; default local.
#   ./scripts/e2e_dev.sh test [ARGS]    # up + reset + pytest; ARGS: a suite name
#                                       # (sources|destinations|dx|schedule|cli|all,
#                                       # or dist / chaos: tests/e2e_distributed, which
#                                       # switch the stack to distributed first)
#                                       # or pytest arguments; none = tests/e2e/
#   ./scripts/e2e_dev.sh reset          # empty Postgres, Kafka topics, ES, mocks; reseed
#   ./scripts/e2e_dev.sh reload         # restart manager + API (picks up code edits)
#   ./scripts/e2e_dev.sh status         # containers and image in use
#   ./scripts/e2e_dev.sh down [--purge] # remove containers and volumes
#                                       # (--purge: also the workspace and the image)
#
# Distributed mode is the production path: the manager sends jobs over Kafka to a
# worker container, and the delivery sink of tests/e2e_distributed runs too, with
# that suite's pipelines loaded. tests/e2e also runs in it (over Kafka).
#
# What it does NOT test, unlike the full run: the wheel, `reflowfy init` as a user
# runs it, the scaffolded Dockerfiles and `uv sync --locked` in the images.
# `scripts/feature_gate.py run e2e` uses the full run; run it
# once before calling a feature done. Not supported here: E2E_COVERAGE_DIR.
#
# Shares e2e_workspace/, the container names and the lock with the full run: only
# one of the two can be up at a time, and the full run replaces this stack.
#
# E2E_TIMINGS_FILE=<path> appends per-step timings (see scripts/e2e_lib.sh).
# E2E_PYTHON_IMAGE / E2E_UV_IMAGE: as for the full run.
# ==============================================================================

set -euo pipefail

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
WORKSPACE="$PROJECT_ROOT/e2e_workspace"

# shellcheck source=scripts/e2e_lib.sh
source "$PROJECT_ROOT/scripts/e2e_lib.sh"

# Bump when the way the dependency image is built changes.
DEPS_IMAGE_RECIPE=3
DEV_COMPOSE=docker-compose.dev.yml
DEV_INFRA_COMPOSE=docker-compose.dev-infra.yml
DEV_DIST_COMPOSE=docker-compose.dev-dist.yml
MODE_FILE=.e2e-dev-mode
# The pipelines the services load (tests.e2e.test_pipelines): the repo's own, plus in
# distributed mode tests/e2e_distributed/pipelines/dist_*.py. A copy, mounted over
# /app/tests/e2e/test_pipelines, refreshed by `up` and `test`.
DEV_PIPELINES=dev-pipelines

# The first two drive `reflowfy build` / `reflowfy run -d` on the workspace, i.e. the
# Dockerfiles and image builds this mode skips; `run -d` would also replace the
# dev containers with built ones. The third reads the workspace's uv.lock, which only
# the full run makes. The full run covers all three.
DESELECT=(
    --deselect "tests/e2e/cli/test_cli_against_services.py::test_build_builds_the_three_images"
    --deselect "tests/e2e/cli/test_cli_against_services.py::test_run_detached_leaves_the_stack_answering"
    --deselect "tests/e2e/cli/test_run_stack.py::test_the_locked_project_has_the_test_tools_and_the_images_do_not"
)

usage() {
    sed -n '2,/^# ====/p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//; /^====/d'
}

# ------------------------------------------------------------------------------
# Helpers
# ------------------------------------------------------------------------------

current_mode() {
    if [ -f "$WORKSPACE/$MODE_FILE" ]; then cat "$WORKSPACE/$MODE_FILE"; else echo local; fi
}

# The app services of the current mode, one per line (read with mapfile).
app_services() {
    printf '%s\n' reflow-manager api
    if [ "$(current_mode)" = distributed ]; then
        printf '%s\n' worker worker-2 worker-3 worker-4 worker-5 worker-6 e2e-sink
    fi
}

# The containers of the current mode's app services (fixed names, see the compose files).
app_containers() {
    local service
    while read -r service; do
        case $service in
            e2e-sink) echo reflofy-e2e-sink ;;
            *) echo "reflofy-e2e-$service" ;;
        esac
    done < <(app_services)
}

# Every compose file of the app, in both modes: the distributed files are always
# listed, so `up` in local mode can still find (and remove) a worker left running.
# The dev files come last: they set EXECUTION_MODE for the current mode, over
# e2e-distributed.override.yml's `distributed`.
app_compose() {
    (cd "$WORKSPACE" && docker compose -f docker-compose.yml \
        -f "$PROJECT_ROOT/scripts/e2e-distributed.override.yml" \
        -f "$PROJECT_ROOT/scripts/e2e-distributed-sink.override.yml" \
        -f "$DEV_COMPOSE" -f "$DEV_DIST_COMPOSE" "$@")
}

infra_compose() {
    (cd "$WORKSPACE" && docker compose -f docker-compose.e2e-infra.yml -f "$DEV_INFRA_COMPOSE" "$@")
}

acquire_lock() {
    # Same lock as run_e2e_tests.sh: both use e2e_workspace/ and the same containers.
    exec 200>"$PROJECT_ROOT/.e2e_workspace.lock"
    if ! flock -n 200; then
        log_error "Another E2E run holds .e2e_workspace.lock (run_e2e_tests.sh or e2e_dev.sh)."
        exit 1
    fi
}

# The host side imports reflowfy from this checkout, not from a wheel a full run
# may have left installed (its EXIT trap re-syncs, but not if it was killed).
ensure_host_env() {
    local where
    # From /, so the checkout is not on sys.path just because it is the cwd.
    where=$(cd / && python -c 'import reflowfy, os; print(os.path.dirname(reflowfy.__file__))' 2>/dev/null || true)
    if [ "$where" != "$PROJECT_ROOT/reflowfy" ]; then
        log_info "Host venv does not import reflowfy from this checkout (${where:-not importable}); running uv sync --all-extras..."
        (cd "$PROJECT_ROOT" && uv sync --all-extras --quiet)
    fi
}

# reflowfy's dependencies, without reflowfy: the code comes from a bind mount.
# Tagged by what it is built from, so it is rebuilt only when that changes.
deps_image_tag() {
    local hash
    hash=$(
        {
            echo "recipe=$DEPS_IMAGE_RECIPE"
            echo "python=${E2E_PYTHON_IMAGE:-}"
            echo "uv=${E2E_UV_IMAGE:-}"
            cat "$PROJECT_ROOT/uv.lock" "$PROJECT_ROOT/Dockerfile.base"
        } | sha256sum | cut -c1-12
    )
    echo "reflowfy-base:deps-$hash"
}

ensure_deps_image() {
    DEPS_IMAGE=$(deps_image_tag)
    export REFLOWFY_BASE_IMAGE="$DEPS_IMAGE"
    if docker image inspect "$DEPS_IMAGE" > /dev/null 2>&1; then
        log_success "Dependency image $DEPS_IMAGE is up to date"
        return 0
    fi

    log_info "Building dependency image $DEPS_IMAGE (uv.lock or Dockerfile.base changed)..."
    local ctx code=0
    ctx=$(mktemp -d "${TMPDIR:-/tmp}/reflowfy-deps-image.XXXXXX")
    _build_deps_image "$ctx" || code=$?
    rm -rf "$ctx"
    [ $code -eq 0 ] && log_success "Dependency image built"
    return $code
}

_build_deps_image() {
    local ctx=$1
    cp "$PROJECT_ROOT/Dockerfile.base" "$ctx/"
    uv export --project "$PROJECT_ROOT" --frozen --no-dev --extra clickhouse --extra ibmmq --extra rabbitmq --no-emit-project --no-hashes \
        --no-header --quiet -o "$ctx/e2e-requirements.txt" || {
        log_error "uv export failed (is uv.lock in sync with pyproject.toml?)"
        return 1
    }
    # boto3 is an optional extra; the S3 tests (moto in the infra stack) need it, as in
    # the full run's image.
    echo "boto3>=1.34.0" >> "$ctx/e2e-requirements.txt"
    # Same edit as the full run's, minus the wheel.
    sed -i "s|^RUN \(.*\)uv pip install \"reflowfy.*|COPY e2e-requirements.txt /tmp/e2e-requirements.txt\nRUN \1uv pip install -r /tmp/e2e-requirements.txt|" "$ctx/Dockerfile.base"
    grep -q "uv pip install -r /tmp/e2e-requirements.txt" "$ctx/Dockerfile.base" || {
        log_error "Could not rewrite Dockerfile.base's install line (did it change shape?)"
        return 1
    }

    add_ibm_mq_client "$ctx" || return 1

    local args=()
    [[ -n "${E2E_PYTHON_IMAGE:-}" ]] && args+=(--build-arg "PYTHON_IMAGE=${E2E_PYTHON_IMAGE}")
    [[ -n "${E2E_UV_IMAGE:-}" ]] && args+=(--build-arg "UV_IMAGE=${E2E_UV_IMAGE}")
    docker build ${args[@]+"${args[@]}"} -f "$ctx/Dockerfile.base" -t "$DEPS_IMAGE" "$ctx"
}

ensure_workspace_scaffolded() {
    local want have=""
    want=$(workspace_recipe_hash)
    [ -f "$WORKSPACE/.e2e-stamp" ] && have=$(cat "$WORKSPACE/.e2e-stamp")
    if [ -f "$WORKSPACE/docker-compose.yml" ] && [ "$want" = "$have" ]; then
        log_success "Workspace is up to date"
        return 0
    fi
    if [ -d "$WORKSPACE" ]; then
        log_info "Workspace out of date (templates, scripts/e2e_lib.sh or the infra compose changed); recreating it..."
        stop_stack
        rm -rf "$WORKSPACE"
    fi
    scaffold_workspace
    cd "$PROJECT_ROOT"
}

# Compose overrides: the app services and the mock servers run the dependency image
# with the repo's code mounted read-only. Rewritten on every `up` (the image tag and
# the paths are in them).
write_dev_overrides() {
    local mounts execution_mode=local
    mounts="      - $PROJECT_ROOT/reflowfy:/opt/reflowfy-src/reflowfy:ro
      - $PROJECT_ROOT/tests:/app/tests:ro
      - $WORKSPACE/$DEV_PIPELINES:/app/tests/e2e/test_pipelines:ro
      - $WORKSPACE/src:/app/src:ro"
    [ "$(current_mode)" = distributed ] && execution_mode=distributed

    cat > "$WORKSPACE/$DEV_COMPOSE" <<EOF
# Written by scripts/e2e_dev.sh; do not edit (rewritten on every run).
# No image build: the dependency image plus the repo's code, mounted read-only.
# The checkout comes first on PYTHONPATH, so it is what \`import reflowfy\` finds.
x-dev-service: &dev-service
  image: $DEPS_IMAGE
  pull_policy: never
  working_dir: /app

services:
  postgres:
    healthcheck:
      interval: 2s
  reflow-manager:
    <<: *dev-service
    command: ["python", "-m", "reflowfy.reflow_manager.app"]
    environment:
      PYTHONPATH: /opt/reflowfy-src:/app/src:/app
      EXECUTION_MODE: $execution_mode
    volumes:
$mounts
    healthcheck:
      interval: 2s
      retries: 60
  api:
    <<: *dev-service
    command: ["python", "-m", "reflowfy.api.app"]
    environment:
      PYTHONPATH: /opt/reflowfy-src:/app/src:/app
    volumes:
$mounts
    healthcheck:
      interval: 2s
      retries: 60
EOF

    # Applied after scripts/e2e-distributed*.override.yml; its services are started
    # only in distributed mode.
    cat > "$WORKSPACE/$DEV_DIST_COMPOSE" <<EOF
# Written by scripts/e2e_dev.sh; do not edit (rewritten on every run).
services:
  worker: &dev-worker
    image: $DEPS_IMAGE
    pull_policy: never
    working_dir: /app
    command: ["python", "-m", "reflowfy.worker.main"]
    environment:
      PYTHONPATH: /opt/reflowfy-src:/app/src:/app
    volumes:
$mounts
  worker-2: *dev-worker
  worker-3: *dev-worker
  worker-4: *dev-worker
  worker-5: *dev-worker
  worker-6: *dev-worker
  e2e-sink:
    volumes:
      - $PROJECT_ROOT/tests:/app/tests:ro
EOF

    cat > "$WORKSPACE/$DEV_INFRA_COMPOSE" <<EOF
# Written by scripts/e2e_dev.sh; do not edit (rewritten on every run).
services:
  e2e-mock-http:
    image: $DEPS_IMAGE
    pull_policy: never
    volumes:
      - $PROJECT_ROOT/tests:/app/tests:ro
  e2e-mock-api:
    image: $DEPS_IMAGE
    pull_policy: never
    volumes:
      - $PROJECT_ROOT/tests:/app/tests:ro
EOF
}

stop_stack() {
    [ -f "$WORKSPACE/docker-compose.yml" ] || return 0
    (cd "$WORKSPACE" && docker compose down --remove-orphans -v 2>/dev/null) || true
    (cd "$WORKSPACE" && docker compose -f docker-compose.e2e-infra.yml down --remove-orphans -v 2>/dev/null) || true
    docker network rm "$E2E_NETWORK" > /dev/null 2>&1 || true
}

wait_for_app() {
    wait_for_service "$E2E_MANAGER_URL/health" "ReflowManager" 120
    wait_for_service "$E2E_API_URL/health" "API" 60
}

# ------------------------------------------------------------------------------
# State reset (the app services must be stopped)
# ------------------------------------------------------------------------------

reset_postgres() {
    log_info "Resetting Postgres (drop and recreate schema public)..."
    docker exec "$E2E_POSTGRES_CONTAINER" psql -q -U reflowfy -d reflowfy -v ON_ERROR_STOP=1 -c "
        SELECT pg_terminate_backend(pid) FROM pg_stat_activity
         WHERE datname = 'reflowfy' AND pid <> pg_backend_pid();
        DROP SCHEMA public CASCADE;
        CREATE SCHEMA public;" > /dev/null
}

# Every non-system index: the seed index and the log indices (reflowfy-logs-*). Names
# are listed, not wildcarded: ES 8 refuses a wildcard DELETE by default.
reset_elasticsearch() {
    log_info "Resetting Elasticsearch indices..."
    local indices
    indices=$(curl -sf "$E2E_ES_URL/_cat/indices?h=index" | grep -v '^\.' | paste -sd, - || true)
    if [ -n "$indices" ]; then
        curl -sf -X DELETE "$E2E_ES_URL/$indices" > /dev/null
    fi
}

# Their state is in memory; a restart takes about a second.
reset_mocks() {
    log_info "Restarting the mock servers..."
    docker restart -t 1 "${E2E_MOCK_CONTAINERS[@]}" > /dev/null
}

# ------------------------------------------------------------------------------
# Modes
# ------------------------------------------------------------------------------

# The pipelines the services load: the repo's tests/e2e/test_pipelines, plus the
# distributed suite's in distributed mode. Copied, not mounted one by one: the
# directory is mounted over /app/tests/e2e/test_pipelines inside the read-only
# tests/ mount, where no new file can be added.
sync_pipelines() {
    local dir="$WORKSPACE/$DEV_PIPELINES"
    rm -rf "$dir"
    mkdir -p "$dir"
    cp -r "$PROJECT_ROOT/tests/e2e/test_pipelines/." "$dir/"
    if [ "$(current_mode)" = distributed ]; then
        cp "$PROJECT_ROOT"/tests/e2e_distributed/pipelines/dist_*.py "$dir/"
    fi
    find "$dir" -name __pycache__ -prune -exec rm -rf {} +
    chmod -R a+rX "$dir"
}

# set_mode local|distributed (before write_dev_overrides).
set_mode() {
    local want=$1
    if [ "$(current_mode)" != "$want" ]; then
        log_info "Switching the dev stack to $want mode"
    fi
    echo "$want" > "$WORKSPACE/$MODE_FILE"
}

# What tests/e2e_distributed reads.
export_dist_env() {
    # `-p tests.e2e_distributed.long_first` is imported before pytest adds the rootdir.
    export PYTHONPATH="$PROJECT_ROOT${PYTHONPATH:+:$PYTHONPATH}"
    export E2E_DIST_MANAGER_URL="$E2E_MANAGER_URL"
    export E2E_DIST_SINK_URL="http://localhost:8090"
    export E2E_DIST_ES=1
    export E2E_DIST_ES_INTERNAL_URL="http://reflofy-e2e-elasticsearch:9200"
    export E2E_DIST_KILL_WORKER_CMD="docker restart -t 0 reflofy-e2e-worker"
    export E2E_DIST_RESTART_MANAGER_CMD="docker restart -t 0 reflofy-e2e-reflow-manager"
    export E2E_DIST_SIGTERM_MANAGER_CMD="docker restart reflofy-e2e-reflow-manager"
    export E2E_DIST_API_URL="$E2E_API_URL"
    export E2E_DIST_RESTART_API_CMD="docker restart -t 1 reflofy-e2e-api"
    # The Kafka-down-at-start test skipped silently without these.
    export E2E_DIST_STOP_KAFKA_CMD="docker stop reflofy-e2e-kafka"
    export E2E_DIST_START_KAFKA_CMD="docker start reflofy-e2e-kafka"
    export E2E_DIST_STOP_POSTGRES_CMD="docker stop $E2E_POSTGRES_CONTAINER"
    export E2E_DIST_START_POSTGRES_CMD="docker start $E2E_POSTGRES_CONTAINER"
    export E2E_DIST_STOP_CLICKHOUSE_CMD="docker stop reflofy-e2e-clickhouse"
    export E2E_DIST_START_CLICKHOUSE_CMD="docker start reflofy-e2e-clickhouse"
    # The stack's scheduler polls every 2 s (configure_workspace); the tests assume 30
    # unless told, and wait that out twice.
    export E2E_DIST_SCHEDULER_POLL_SECONDS=2
    # Lets the schedule test make its schedule due instead of waiting for the cron minute.
    export E2E_DIST_DATABASE_URL="postgresql://reflowfy:reflowfy@localhost:5433/reflowfy"
}

# ------------------------------------------------------------------------------
# Commands
# ------------------------------------------------------------------------------

# cmd_up [--distributed|--local]
cmd_up() {
    local mode_arg=${1:-}
    timer_start "preflight"
    docker_preflight
    ensure_host_env

    timer_start "dependency image"
    ensure_deps_image

    # The API serves reflowfy/ui_dist (the mounted checkout's) at /ui; build it once, as the
    # full run does. `./scripts/build_ui.sh` again picks up console changes.
    if [[ ! -f "$PROJECT_ROOT/reflowfy/ui_dist/index.html" ]]; then
        timer_start "build ui"
        "$PROJECT_ROOT/scripts/build_ui.sh"
    fi

    timer_start "workspace"
    ensure_workspace_scaffolded
    case $mode_arg in
        --distributed) set_mode distributed ;;
        --local) set_mode local ;;
        "") [ -f "$WORKSPACE/$MODE_FILE" ] || set_mode local ;;
        *) log_error "up: unknown option $mode_arg"; return 2 ;;
    esac
    write_dev_overrides
    sync_pipelines

    timer_start "start infrastructure"
    # A no-op for containers already running with the same configuration. No
    # --remove-orphans: both files are one compose project, so each file's services
    # are the other's "orphans".
    infra_compose up -d
    timer_start "ClickHouse tables"
    init_clickhouse || return 1
    local services
    mapfile -t services < <(app_services)
    app_compose up -d --no-build postgres "${services[@]}"
    if [ "$(current_mode)" = local ]; then
        app_compose rm -sf worker worker-2 worker-3 worker-4 worker-5 worker-6 e2e-sink > /dev/null 2>&1 || true
    fi

    timer_start "wait for services"
    wait_for_kafka 120
    # The worker subscribes to reflow.jobs; create the topics before it needs them.
    create_kafka_topics
    wait_for_postgres
    wait_for_stack
    wait_for_extra_services
    timer_stop
}

# In distributed mode, the worker's metrics port and the sink.
wait_for_extra_services() {
    if [ "$(current_mode)" = distributed ]; then
        wait_for_service "http://localhost:9102/metrics" "Worker" 120
        wait_for_service "http://localhost:8090/health" "Sink" 60
    fi
}

cmd_reset() {
    # The containers exist (`up` ran): stop and start them with docker itself, all at
    # once. `docker compose start/up` starts them one after another in dependency
    # order and waits for each healthcheck (the manager's runs every 2 s), which cost
    # ~6 s per reset; the API only forwards to the manager and needs no order.
    local containers
    mapfile -t containers < <(app_containers)

    timer_start "stop app services"
    docker stop -t 1 "${containers[@]}" > /dev/null

    timer_start "reset Postgres"
    reset_postgres
    timer_start "reset Kafka"
    reset_kafka_topics
    timer_start "reset Elasticsearch"
    reset_elasticsearch
    timer_start "reset ClickHouse"
    init_clickhouse --fresh
    timer_start "restart mocks"
    reset_mocks
    sync_pipelines

    timer_start "start app services"
    docker start "${containers[@]}" > /dev/null
    wait_for_app
    wait_for_extra_services
    wait_for_service "http://localhost:8091/health" "Mock HTTP server" 60
    wait_for_service "http://localhost:8092/health" "Mock API server" 60

    timer_start "seed test data"
    cd "$PROJECT_ROOT"
    seed_test_data
    if [ "$(current_mode)" = distributed ]; then
        log_info "  - Elasticsearch docs for the distributed suite (needs_es)..."
        uv run --no-sync python scripts/seed_es_docs.py --url "$E2E_ES_URL" --count 20000
    fi
    timer_stop
}

cmd_reload() {
    local containers
    mapfile -t containers < <(app_containers)
    timer_start "restart app services"
    sync_pipelines
    docker restart -t 1 "${containers[@]}" > /dev/null
    wait_for_app
    wait_for_extra_services
    timer_stop
}

cmd_test() {
    local args=("$@") paths mode_arg="" phases="" chaos_phases=""
    case ${args[0]:-} in
        dist | distributed)
            mode_arg=--distributed
            # Most of this suite waits (rate limits, pauses, polls), not the machine:
            # 12 processes on 4 cores take it from ~13 min to under 2 (8: ~2, 16: no
            # better; worksteal measured slower). Every test has its own sink channel.
            args=(tests/e2e_distributed -m "not chaos" -n "${E2E_DIST_XDIST:-12}" --dist load
                  -p tests.e2e_distributed.long_first "${args[@]:1}")
            ;;
        chaos)
            mode_arg=--distributed
            args=(tests/e2e_distributed -m chaos "${args[@]:1}")
            chaos_phases=1
            ;;
        "" | -*)
            # Options only (or nothing): run all of tests/e2e with them. Without a
            # path pytest would collect the whole of tests/, unit tests included.
            # In three phases (tests/e2e/conftest.py): in parallel, one group per file
            # or shared resource; then the tests that count the mock /webhook, which
            # everything else writes to; then the few that restart a service.
            args=(tests/e2e/ "${args[@]}")
            phases=1
            ;;
        *)
            if paths=$(suite_paths "${args[0]}") && [ -n "$paths" ]; then
                local paths_arr
                read -r -a paths_arr <<< "$paths"
                args=("${paths_arr[@]}" "${args[@]:1}")
            fi
            ;;
    esac

    cmd_up $mode_arg
    cmd_reset

    timer_start "tests"
    cd "$PROJECT_ROOT"
    export_test_env
    [ "$(current_mode)" = distributed ] && export_dist_env
    local code=0
    if [ -n "$chaos_phases" ]; then
        # Worker kills and the API restart together: each test tolerates a worker
        # killed at any moment (that is what it checks). Then the manager restarts,
        # one at a time: a restart fails any other run that is still planning. -k matches
        # marker names too: @pytest.mark.exclusive_manager tests (ClickHouse stopped, the
        # sync's watermarks rewound) run in that phase as well.
        pytest "${args[@]}" -k "not manager" -n "${E2E_CHAOS_XDIST:-6}" --dist load \
            -v --tb=short -ra || code=$?
        pytest "${args[@]}" -k manager -v --tb=short -ra || code=$?
    elif [ -n "$phases" ]; then
        pytest "${args[@]}" "${DESELECT[@]}" -m "not serial and not webhook_reader" \
            -n "${E2E_XDIST:-6}" --dist loadgroup -v --tb=short -ra || code=$?
        pytest "${args[@]}" "${DESELECT[@]}" -m webhook_reader -v --tb=short -ra || code=$?
        pytest "${args[@]}" "${DESELECT[@]}" -m serial -v --tb=short -ra || code=$?
    else
        pytest "${args[@]}" "${DESELECT[@]}" -v --tb=short -ra || code=$?
    fi
    timer_stop
    if [ $code -eq 0 ]; then
        log_success "E2E tests passed (dev stack, $(current_mode) mode)"
    else
        log_error "E2E tests failed (exit code $code)"
    fi
    return $code
}

cmd_status() {
    log_info "Dependency image for the current uv.lock: $(deps_image_tag)"
    if [ ! -f "$WORKSPACE/docker-compose.yml" ]; then
        log_warning "No workspace; run: $0 up"
        return 0
    fi
    log_info "Mode: $(current_mode)"
    docker ps -a --filter "name=reflofy-e2e-" --format 'table {{.Names}}\t{{.Status}}\t{{.Image}}'
}

cmd_down() {
    stop_stack
    log_success "Stack removed"
    if [ "${1:-}" = "--purge" ]; then
        rm -rf "$WORKSPACE"
        docker image ls --format '{{.Repository}}:{{.Tag}}' \
            | grep '^reflowfy-base:deps-' | xargs -r docker image rm > /dev/null || true
        log_success "Workspace and dependency images removed"
    fi
}

# ------------------------------------------------------------------------------

COMMAND=${1:-}
[ $# -gt 0 ] && shift

case $COMMAND in
    up | test | reset | reload | down)
        acquire_lock
        trap 'timer_report "e2e_dev $COMMAND"' EXIT
        ;;
esac

require_stack() {
    [ -f "$WORKSPACE/$DEV_COMPOSE" ] || { log_error "No dev stack; run: $0 up"; exit 1; }
}

case $COMMAND in
    up) cmd_up "$@" ;;
    test) cmd_test "$@" ;;
    reset) require_stack; cmd_reset ;;
    reload) require_stack; cmd_reload ;;
    status) cmd_status ;;
    down) cmd_down "$@" ;;
    -h | --help | help | "") usage ;;
    *)
        log_error "Unknown command: $COMMAND"
        usage
        exit 2
        ;;
esac
