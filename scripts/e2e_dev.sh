#!/bin/bash
# ==============================================================================
# E2E dev stack: a stack that stays up between test runs.
#
# scripts/run_e2e_tests.sh starts from zero every time (wheel, scaffold, images,
# Kafka, Elasticsearch). This script keeps all of that and, per run, only resets the
# state and restarts the two app services, which run the repo's code by bind mount:
#
#   ./scripts/e2e_dev.sh up             # start / bring up to date (idempotent)
#   ./scripts/e2e_dev.sh test [ARGS]    # up + reset + pytest; ARGS: a suite name
#                                       # (sources|destinations|dx|schedule|cli|all)
#                                       # or pytest arguments; none = tests/e2e/
#   ./scripts/e2e_dev.sh reset          # empty Postgres, Kafka topics, ES, mocks; reseed
#   ./scripts/e2e_dev.sh reload         # restart manager + API (picks up code edits)
#   ./scripts/e2e_dev.sh status         # containers and image in use
#   ./scripts/e2e_dev.sh down [--purge] # remove containers and volumes
#                                       # (--purge: also the workspace and the image)
#
# What it does NOT test, unlike the full run: the wheel, `reflowfy init` as a user
# runs it, the scaffolded Dockerfiles and `uv sync --locked` in the images. CI, the
# nightly workflow and `scripts/feature_gate.py run e2e` use the full run; run it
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
DEPS_IMAGE_RECIPE=1
DEV_COMPOSE=docker-compose.dev.yml
DEV_INFRA_COMPOSE=docker-compose.dev-infra.yml
APP_SERVICES=(reflow-manager api)

# These two drive `reflowfy build` / `reflowfy run -d` on the workspace, i.e. the
# Dockerfiles and image builds this mode skips; `run -d` would also replace the
# dev containers with built ones. The full run covers them.
DESELECT=(
    --deselect "tests/e2e/cli/test_cli_against_services.py::test_build_builds_the_three_images"
    --deselect "tests/e2e/cli/test_cli_against_services.py::test_run_detached_leaves_the_stack_answering"
)

usage() {
    sed -n '2,/^# ====/p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//; /^====/d'
}

# ------------------------------------------------------------------------------
# Helpers
# ------------------------------------------------------------------------------

app_compose() {
    (cd "$WORKSPACE" && docker compose -f docker-compose.yml -f "$DEV_COMPOSE" "$@")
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
    uv export --project "$PROJECT_ROOT" --frozen --no-dev --no-emit-project --no-hashes \
        --no-header --quiet -o "$ctx/e2e-requirements.txt" || {
        log_error "uv export failed (is uv.lock in sync with pyproject.toml?)"
        return 1
    }
    # Same edit as the full run's, minus the wheel.
    sed -i "s|^RUN \(.*\)uv pip install \"reflowfy.*|COPY e2e-requirements.txt /tmp/e2e-requirements.txt\nRUN \1uv pip install -r /tmp/e2e-requirements.txt|" "$ctx/Dockerfile.base"
    grep -q "uv pip install -r /tmp/e2e-requirements.txt" "$ctx/Dockerfile.base" || {
        log_error "Could not rewrite Dockerfile.base's install line (did it change shape?)"
        return 1
    }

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
        log_info "Workspace out of date (templates or scripts/e2e_lib.sh changed); recreating it..."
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
    local mounts
    mounts="      - $PROJECT_ROOT/reflowfy:/opt/reflowfy-src/reflowfy:ro
      - $PROJECT_ROOT/tests:/app/tests:ro
      - $WORKSPACE/src:/app/src:ro"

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

# A broker that stays up keeps every message: the Kafka tests read from `earliest`
# with a new consumer group, so they would see earlier runs' messages. Delete every
# non-internal topic (tests may have auto-created more than E2E_TOPICS), wait until
# the deletions are done, then create the E2E topics again.
reset_kafka() {
    log_info "Resetting Kafka topics..."
    docker exec "$E2E_KAFKA_CONTAINER" bash -c '
        b=localhost:29092
        list() { kafka-topics --list --bootstrap-server "$b" 2>/dev/null | grep -v "^_" || true; }
        for topic in $(list); do
            kafka-topics --delete --topic "$topic" --bootstrap-server "$b" > /dev/null 2>&1 &
        done
        wait
        for _ in $(seq 1 30); do
            left=$(list)
            [ -z "$left" ] && exit 0
            sleep 1
        done
        echo "topics still present after delete: $left" >&2
        exit 1'
    create_kafka_topics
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
# Commands
# ------------------------------------------------------------------------------

cmd_up() {
    timer_start "preflight"
    docker_preflight
    ensure_host_env

    timer_start "dependency image"
    ensure_deps_image

    timer_start "workspace"
    ensure_workspace_scaffolded
    write_dev_overrides

    timer_start "start infrastructure"
    # A no-op for containers already running with the same configuration. No
    # --remove-orphans: both files are one compose project, so each file's services
    # are the other's "orphans".
    infra_compose up -d
    app_compose up -d --no-build postgres "${APP_SERVICES[@]}"

    timer_start "wait for services"
    wait_for_kafka 120
    wait_for_postgres
    wait_for_stack
    wait_for_service "$E2E_API_URL/health" "API" 60
    timer_stop
}

cmd_reset() {
    timer_start "stop app services"
    app_compose stop -t 5 "${APP_SERVICES[@]}"

    timer_start "reset Postgres"
    reset_postgres
    timer_start "reset Kafka"
    reset_kafka
    timer_start "reset Elasticsearch"
    reset_elasticsearch
    timer_start "restart mocks"
    reset_mocks

    timer_start "start app services"
    # --no-deps: Postgres is already up, and the waits below are ours.
    app_compose up -d --no-build --no-deps "${APP_SERVICES[@]}"
    wait_for_app
    wait_for_service "http://localhost:8091/health" "Mock HTTP server" 60
    wait_for_service "http://localhost:8092/health" "Mock API server" 60

    timer_start "seed test data"
    cd "$PROJECT_ROOT"
    seed_test_data
    timer_stop
}

cmd_reload() {
    timer_start "restart app services"
    app_compose restart -t 5 "${APP_SERVICES[@]}"
    wait_for_app
    timer_stop
}

cmd_test() {
    cmd_up
    cmd_reset

    timer_start "tests"
    cd "$PROJECT_ROOT"
    export_test_env
    local args=("$@") paths
    if [ ${#args[@]} -eq 0 ]; then
        args=(tests/e2e/)
    elif paths=$(suite_paths "${args[0]}") && [ -n "$paths" ]; then
        read -r -a paths_arr <<< "$paths"
        args=("${paths_arr[@]}" "${args[@]:1}")
    fi
    local code=0
    pytest "${args[@]}" "${DESELECT[@]}" -v --tb=short -ra || code=$?
    timer_stop
    if [ $code -eq 0 ]; then
        log_success "E2E tests passed (dev stack)"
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

case $COMMAND in
    up) cmd_up ;;
    test) cmd_test "$@" ;;
    reset)
        [ -f "$WORKSPACE/$DEV_COMPOSE" ] || { log_error "No dev stack; run: $0 up"; exit 1; }
        cmd_reset
        ;;
    reload)
        [ -f "$WORKSPACE/$DEV_COMPOSE" ] || { log_error "No dev stack; run: $0 up"; exit 1; }
        cmd_reload
        ;;
    status) cmd_status ;;
    down) cmd_down "$@" ;;
    -h | --help | help | "") usage ;;
    *)
        log_error "Unknown command: $COMMAND"
        usage
        exit 2
        ;;
esac
