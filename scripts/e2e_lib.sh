# shellcheck shell=bash disable=SC2034
# ==============================================================================
# Shared pieces of the E2E runners: scripts/run_e2e_tests.sh (full, from scratch)
# and scripts/e2e_dev.sh (persistent stack). Sourced, never run.
#
# Whatever both runners must do the same way lives here — how the workspace is
# scaffolded and edited, the Kafka topics, the waits, the seed data, the test
# environment — so the fast mode cannot drift from the full run.
#
# Needs PROJECT_ROOT and WORKSPACE set by the caller.
# ==============================================================================

: "${PROJECT_ROOT:?PROJECT_ROOT must be set before sourcing e2e_lib.sh}"
: "${WORKSPACE:?WORKSPACE must be set before sourcing e2e_lib.sh}"

# Pin every uv command to THIS project's venv.
#
# The run cd's into $WORKSPACE, so uv searches upward for a pyproject.toml. If this
# checkout is nested inside another project — a git worktree under .claude/worktrees/
# is exactly that — uv finds the OUTER pyproject.toml and installs into the outer
# project's venv, silently replacing its dependencies. Naming the environment
# explicitly stops the search from ever mattering.
#
# E2E_HOST_VENV picks the venv (default this repo's .venv). run_e2e_tests.sh sets its own,
# .venv-e2e: it force-installs the built wheel there, which in .venv clashed with anything
# else using it at the same time (the feature gates' unit/ci runs, `run fast`).
E2E_HOST_VENV="${E2E_HOST_VENV:-$PROJECT_ROOT/.venv}"
export UV_PROJECT_ENVIRONMENT="$E2E_HOST_VENV"
# `uv pip` ignores UV_PROJECT_ENVIRONMENT: it resolves VIRTUAL_ENV first, then
# searches cwd and its parents for a .venv. `uv pip install --force-reinstall`
# on the built wheel is the call that rewrites dependencies, so it needs the
# same pin or the upward search is back.
export VIRTUAL_ENV="$E2E_HOST_VENV"
# pytest is invoked bare, which otherwise requires the caller to have activated a
# venv first. Putting this venv's bin on PATH is what activation does.
export PATH="$E2E_HOST_VENV/bin:$PATH"

# Fixed names the tests and the compose edits rely on. (Some are used only by
# e2e_dev.sh: SC2034 is disabled for this file at the top.)
E2E_NETWORK="e2e_workspace_reflowfy-network"
E2E_KAFKA_CONTAINER="reflofy-e2e-kafka"
E2E_POSTGRES_CONTAINER="reflofy-e2e-postgres"
E2E_RABBITMQ_CONTAINER="reflofy-e2e-rabbitmq"
E2E_MOCK_CONTAINERS=(reflofy-e2e-mock-http reflofy-e2e-mock-api)
E2E_ES_URL="http://localhost:9201"
E2E_CLICKHOUSE_URL="http://localhost:8124"
E2E_CLICKHOUSE_PASSWORD="e2e"
E2E_IBM_MQ_REST_URL="https://localhost:9444"
E2E_MANAGER_URL="http://localhost:8002"
E2E_API_URL="http://localhost:8003"

# e2e-rd-*: one @destination(per_record=True) job writes to all three
# (tests/e2e/destinations/test_record_destination.py).
# NAME or NAME:PARTITIONS. reflow.jobs has 6, one per worker of the distributed stack, so
# every worker takes jobs (the manager sends them unkeyed, spread over the partitions); the test topics
# keep 1, since the ordering tests read one partition.
E2E_TOPICS=(reflow.jobs:6 e2e-test-destination e2e-kafka-concurrency e2e-kafka-headers
            e2e-rd-eu e2e-rd-us e2e-rd-apac e2e-cli)

# ------------------------------------------------------------------------------
# Output
# ------------------------------------------------------------------------------
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m'

log_info() { echo -e "${BLUE}[INFO]${NC} $1"; }
log_success() { echo -e "${GREEN}[SUCCESS]${NC} $1"; }
log_warning() { echo -e "${YELLOW}[WARNING]${NC} $1"; }
log_error() { echo -e "${RED}[ERROR]${NC} $1"; }

# ------------------------------------------------------------------------------
# One stack per machine
# ------------------------------------------------------------------------------
# The container names and the ports are fixed, so every checkout on this machine (worktrees,
# other clones) shares one stack. A second run waits for the first instead of replacing its
# containers while its tests go on. Call it before arming any trap that cleans up.
# E2E_LOCK_HELD=1: the caller holds the lock for a series of commands (upgrade_check.py).
E2E_LOCK="$HOME/.cache/reflowfy/e2e.lock"

acquire_e2e_lock() {
    [ "${E2E_LOCK_HELD:-}" = 1 ] && return 0
    mkdir -p "$(dirname "$E2E_LOCK")"
    exec 200>>"$E2E_LOCK" # >>: the line in it is the holder's
    if ! flock -n 200; then
        log_info "The e2e stack is in use; waiting for: $(cat "$E2E_LOCK")"
        flock 200
    fi
    echo "$(basename "$0"), process $$, in $PROJECT_ROOT, since $(date '+%F %T')" > "$E2E_LOCK"
}

# ------------------------------------------------------------------------------
# Step timing
#
#   timer_start "build wheel"   # ends the step in progress, if any, and starts one
#   timer_stop                  # ends the step in progress
#   timer_report                # table of every step + total; call it from the EXIT trap
#
# E2E_TIMINGS_FILE=<path> also appends one tab-separated line per step
# (timestamp, runner, git revision, step, seconds), to compare runs over time.
# ------------------------------------------------------------------------------
_TIMING_NAMES=()
_TIMING_SECS=()
_TIMER_NAME=""
_TIMER_T0=""
_TIMER_RUN_T0=""

_timer_now() {
    # EPOCHREALTIME (bash 5) has sub-second precision; `date +%s` is the fallback.
    if [ -n "${EPOCHREALTIME:-}" ]; then
        printf '%s' "${EPOCHREALTIME/,/.}"
    else
        date +%s
    fi
}

_timer_diff() {
    awk -v a="$1" -v b="$2" 'BEGIN { printf "%.1f", b - a }'
}

timer_start() {
    timer_stop
    [ -n "$_TIMER_RUN_T0" ] || _TIMER_RUN_T0=$(_timer_now)
    _TIMER_NAME=$1
    _TIMER_T0=$(_timer_now)
}

timer_stop() {
    [ -n "$_TIMER_NAME" ] || return 0
    _TIMING_NAMES+=("$_TIMER_NAME")
    _TIMING_SECS+=("$(_timer_diff "$_TIMER_T0" "$(_timer_now)")")
    _TIMER_NAME=""
}

# timer_report <runner label>
timer_report() {
    timer_stop
    [ "${#_TIMING_NAMES[@]}" -gt 0 ] || return 0
    local runner=${1:-e2e} total i stamp rev
    total=$(_timer_diff "$_TIMER_RUN_T0" "$(_timer_now)")
    echo ""
    echo -e "${BLUE}---- Step timings ($runner) ----${NC}"
    for i in "${!_TIMING_NAMES[@]}"; do
        printf '  %-48s %8ss\n' "${_TIMING_NAMES[$i]}" "${_TIMING_SECS[$i]}"
    done
    printf '  %-48s %8ss\n' "TOTAL" "$total"
    if [ -n "${E2E_TIMINGS_FILE:-}" ]; then
        stamp=$(date -u +%Y-%m-%dT%H:%M:%SZ)
        rev=$(git -C "$PROJECT_ROOT" rev-parse --short HEAD 2>/dev/null || echo unknown)
        {
            for i in "${!_TIMING_NAMES[@]}"; do
                printf '%s\t%s\t%s\t%s\t%s\n' "$stamp" "$runner" "$rev" "${_TIMING_NAMES[$i]}" "${_TIMING_SECS[$i]}"
            done
            printf '%s\t%s\t%s\t%s\t%s\n' "$stamp" "$runner" "$rev" "TOTAL" "$total"
        } >> "$E2E_TIMINGS_FILE" || log_warning "Could not append timings to $E2E_TIMINGS_FILE"
    fi
}

# ------------------------------------------------------------------------------
# Docker
# ------------------------------------------------------------------------------

# Fails (returns 1) on a Docker daemon that cannot start containers.
docker_preflight() {
    if ! docker info > /dev/null 2>&1; then
        log_error "The Docker daemon is not reachable (docker info failed)."
        return 1
    fi

    local docker_client docker_server ctd_running ctd_shim
    docker_client=$(docker version --format '{{.Client.Version}}' 2>/dev/null || echo "")
    docker_server=$(docker version --format '{{.Server.Version}}' 2>/dev/null || echo "")
    if [ -n "$docker_client" ] && [ -n "$docker_server" ] && \
       [ "$docker_client" != "$docker_server" ]; then
        log_warning "Docker client ($docker_client) != server ($docker_server)."
        log_warning "The docker daemon was not restarted after an upgrade."
        log_warning "Fix: sudo systemctl restart docker"
    fi

    # The check that actually matters. containerd -- not dockerd -- spawns the
    # shim, so an upgrade that restarts docker but not containerd leaves a
    # running containerd from before the upgrade exec'ing the new shim binary.
    # They disagree on the shim's bootstrap format and EVERY container dies with
    # a mangled protocol string:
    #   failed to start shim: ... unsupported protocol: Yunix
    # Matching docker/client versions do not rule this out, so compare the
    # containerd revision docker reports against the shim binary on disk.
    ctd_running=$(docker info --format '{{.ContainerdCommit.ID}}' 2>/dev/null || echo "")
    ctd_shim=$(containerd-shim-runc-v2 -v 2>/dev/null | awk '/Revision/{print $2}')
    if [ -n "$ctd_running" ] && [ -n "$ctd_shim" ] && [ "$ctd_running" != "$ctd_shim" ]; then
        log_error "containerd revision mismatch — containers cannot start."
        log_error "  running containerd: $ctd_running"
        log_error "  shim on disk:       $ctd_shim"
        log_error "containerd was not restarted after an upgrade."
        log_error "Fix: sudo systemctl restart containerd docker"
        return 1
    fi
}

# IBM's MQ client library, which ibm_mq_destination loads and reflowfy does not ship:
# added to the base image by the step the docs give a user for their own Dockerfile.
IBM_MQ_CLIENT_ARCHIVE="10.0.1.0-IBM-MQC-Redist-LinuxX64.tar.gz"
IBM_MQ_CLIENT_SHA256="f8f467d5e42001cc5cbe780b07d971fd2b0850de321753c4814ceced5248915e"
IBM_MQ_CLIENT_URL="${E2E_IBM_MQ_CLIENT_URL:-https://public.dhe.ibm.com/ibmdl/export/pub/software/websphere/messaging/mqdev/redist}"

# add_ibm_mq_client <build context holding Dockerfile.base>
add_ibm_mq_client() {
    local context=$1 cache="${XDG_CACHE_HOME:-$HOME/.cache}/reflowfy-e2e"
    local archive="$cache/$IBM_MQ_CLIENT_ARCHIVE"
    if ! echo "$IBM_MQ_CLIENT_SHA256  $archive" | sha256sum --check --status 2> /dev/null; then
        log_info "Downloading IBM's MQ client (76 MB, once)..."
        mkdir -p "$cache"
        curl -fsSL --retry 3 -o "$archive" "$IBM_MQ_CLIENT_URL/$IBM_MQ_CLIENT_ARCHIVE" || {
            log_error "Could not download $IBM_MQ_CLIENT_URL/$IBM_MQ_CLIENT_ARCHIVE"
            return 1
        }
        echo "$IBM_MQ_CLIENT_SHA256  $archive" | sha256sum --check --status || {
            log_error "$archive is not the expected file (sha256)"
            return 1
        }
    fi
    cp "$archive" "$context/"
    # Before reflowfy's own layers, so that a new wheel does not run it again
    sed "s/@ARCHIVE@/$IBM_MQ_CLIENT_ARCHIVE/" "$PROJECT_ROOT/scripts/e2e_ibm_mq_client.dockerfile" \
        > "$context/ibm-mq-client.dockerfile"
    sed -i "/^RUN uv venv /r $context/ibm-mq-client.dockerfile" "$context/Dockerfile.base"
    grep -q "^ENV LD_LIBRARY_PATH=/opt/mqm/lib64" "$context/Dockerfile.base" || {
        log_error "Could not add the IBM MQ client to Dockerfile.base (did it change shape?)"
        return 1
    }
}

# prepare_base_dockerfile <build context> [wheel in it]
#
# Copies the repo's Dockerfile.base to the context and swaps its PyPI install (the
# templated RUN line) for reflowfy's dependencies from the repo's uv.lock, then the wheel
# if there is one. The dependencies are a layer of their own, before the wheel, which is
# new on every run: they are installed again only when uv.lock changes. The wheel is
# installed with its dependencies resolved (not --no-deps), so a requirement the lock
# does not satisfy is still installed rather than silently missing.
prepare_base_dockerfile() {
    local context=$1 wheel=${2:-} requirements=e2e-requirements.txt install
    cp "$PROJECT_ROOT/Dockerfile.base" "$context/" || return 1
    uv export --project "$PROJECT_ROOT" --frozen --no-dev --extra clickhouse --extra ibmmq --extra rabbitmq --no-emit-project --no-hashes \
        --no-header --quiet -o "$context/$requirements" || {
        log_error "uv export failed (is uv.lock in sync with pyproject.toml?)"
        return 1
    }
    # s3_source's optional dependency: the S3 tests read from the e2e-s3 server.
    echo "boto3>=1.34.0" >> "$context/$requirements"
    install="COPY $requirements /tmp/$requirements\nRUN \1uv pip install -r /tmp/$requirements"
    if [ -n "$wheel" ]; then
        install+="\nCOPY $wheel /tmp/$wheel\nRUN \1uv pip install /tmp/$wheel"
    fi
    sed -i "s|^RUN \(.*\)uv pip install \"reflowfy.*|$install|" "$context/Dockerfile.base"
    grep -q "uv pip install -r /tmp/$requirements" "$context/Dockerfile.base" || {
        log_error "Could not rewrite Dockerfile.base's install line (did it change shape?)"
        return 1
    }
    add_ibm_mq_client "$context"
}

# build_base_image <build context> <tag>
#
# E2E_PYTHON_IMAGE / E2E_UV_IMAGE swap the base's FROM images, e.g. for a runner behind a
# TLS-intercepting proxy (a python image that trusts its CA) or with no access to ghcr.io /
# Docker Hub. Unset: Dockerfile.base's defaults.
build_base_image() {
    local context=$1 tag=$2 args=()
    [[ -n "${E2E_PYTHON_IMAGE:-}" ]] && args+=(--build-arg "PYTHON_IMAGE=${E2E_PYTHON_IMAGE}")
    [[ -n "${E2E_UV_IMAGE:-}" ]] && args+=(--build-arg "UV_IMAGE=${E2E_UV_IMAGE}")
    docker build ${args[@]+"${args[@]}"} -f "$context/Dockerfile.base" -t "$tag" "$context"
}

# ------------------------------------------------------------------------------
# Waits
# ------------------------------------------------------------------------------
# wait_for_service <url> <name> [seconds] [curl options...]
wait_for_service() {
    local url=$1
    local name=$2
    local max_wait=${3:-60}

    log_info "Waiting for $name at $url..."

    # A deadline rather than a sum of sleeps, and a short sleep: the services come up
    # while other steps run, so most of these checks pass on the first try or soon after.
    local deadline=$((SECONDS + max_wait))
    while [ $SECONDS -lt $deadline ]; do
        if curl -sf "${@:4}" "$url" > /dev/null 2>&1; then
            log_success "$name is ready"
            return 0
        fi
        sleep 0.5
        echo -n "."
    done
    echo ""

    log_error "$name not available after ${max_wait}s"
    return 1
}

# Kafka topic chores go through scripts/e2e_kafka.py: one Python process on the host
# (aiokafka admin, the SASL listener on localhost:9095) instead of a `kafka-topics`
# JVM per call (~2 s each) through `docker exec`.
e2e_kafka() {
    python "$PROJECT_ROOT/scripts/e2e_kafka.py" "$@"
}

wait_for_kafka() {
    local max_wait=${1:-90}
    log_info "Waiting for Kafka to be healthy..."
    if e2e_kafka wait --timeout "$max_wait"; then
        log_success "Kafka is ready"
        return 0
    fi
    log_error "Kafka not ready after ${max_wait}s"
    log_info "Kafka logs:"
    docker logs "$E2E_KAFKA_CONTAINER" 2>&1 | tail -30
    return 1
}

wait_for_postgres() {
    log_info "Waiting for PostgreSQL..."
    local i
    for i in $(seq 1 120); do
        if docker exec "$E2E_POSTGRES_CONTAINER" pg_isready -U reflowfy > /dev/null 2>&1; then
            log_success "PostgreSQL is ready"
            return 0
        fi
        sleep 0.5
    done
    log_error "PostgreSQL not ready after 60s"
    return 1
}

# Elasticsearch, the manager and the mock servers (Postgres and Kafka have their own).
wait_for_stack() {
    wait_for_service "$E2E_ES_URL/_cluster/health" "Elasticsearch" 90 || return 1
    wait_for_service "$E2E_MANAGER_URL/health" "ReflowManager" 120 || return 1
    # The API starts after the manager (depends_on): tests reach it from the first one.
    wait_for_service "$E2E_API_URL/health" "API" 60 || return 1
    wait_for_service "http://localhost:8091/health" "Mock HTTP server" 60 || return 1
    # Its REST API starts last, some seconds after the queue manager
    wait_for_service "$E2E_IBM_MQ_REST_URL/ibmmq/rest/v3/login" "IBM MQ" 120 \
        --insecure --noproxy localhost --user app:passw0rd || return 1
    wait_for_service "http://localhost:8092/health" "Mock API server" 60 || {
        log_warning "Mock API server not available"
    }
    wait_for_rabbitmq 60 || return 1
}

# The listener opens last, once the broker is up. Asked inside the container: Docker's
# own proxy answers on the host port before that.
wait_for_rabbitmq() {
    local max_wait=$1 waited=0
    until docker exec "$E2E_RABBITMQ_CONTAINER" nc -z 127.0.0.1 5672 2> /dev/null; do
        if [ "$waited" -ge "$max_wait" ]; then
            log_error "RabbitMQ did not start within ${max_wait}s"
            return 1
        fi
        sleep 1
        waited=$((waited + 1))
    done
    log_success "RabbitMQ is ready"
}

# The history tables, made as a user makes them (`reflowfy analytics init`), before the
# manager starts: its sync waits for them. With --fresh the database is dropped first.
init_clickhouse() {
    wait_for_service "$E2E_CLICKHOUSE_URL/ping" "ClickHouse" 90 || return 1
    if [ "${1:-}" = --fresh ]; then
        curl -sf -u "default:$E2E_CLICKHOUSE_PASSWORD" "$E2E_CLICKHOUSE_URL/" \
            --data-binary 'DROP DATABASE IF EXISTS reflowfy SYNC' > /dev/null || return 1
        curl -sf -u "default:$E2E_CLICKHOUSE_PASSWORD" "$E2E_CLICKHOUSE_URL/" \
            --data-binary 'DROP DATABASE IF EXISTS otel SYNC' > /dev/null || return 1
    fi
    CLICKHOUSE_URL="$E2E_CLICKHOUSE_URL" CLICKHOUSE_PASSWORD="$E2E_CLICKHOUSE_PASSWORD" \
        TELEMETRY_ENABLED=true uv run --no-sync python -m reflowfy.cli.main analytics init > /dev/null || {
        log_error "reflowfy analytics init failed"
        return 1
    }
    # The /analytics/* routes read as a user that may only SELECT, as a deployment's does
    curl -sf -u "default:$E2E_CLICKHOUSE_PASSWORD" "$E2E_CLICKHOUSE_URL/" --data-binary \
        "CREATE USER IF NOT EXISTS reflowfy_reader IDENTIFIED BY '$E2E_CLICKHOUSE_PASSWORD'" \
        > /dev/null || return 1
    curl -sf -u "default:$E2E_CLICKHOUSE_PASSWORD" "$E2E_CLICKHOUSE_URL/" --data-binary \
        'GRANT SELECT ON reflowfy.*, SELECT ON otel.* TO reflowfy_reader' > /dev/null || return 1
    # The collector's user may insert, and read only what the trace-id view selects
    curl -sf -u "default:$E2E_CLICKHOUSE_PASSWORD" "$E2E_CLICKHOUSE_URL/" --data-binary \
        "CREATE USER IF NOT EXISTS reflowfy_collector IDENTIFIED BY '$E2E_CLICKHOUSE_PASSWORD'" \
        > /dev/null || return 1
    curl -sf -u "default:$E2E_CLICKHOUSE_PASSWORD" "$E2E_CLICKHOUSE_URL/" --data-binary \
        'GRANT INSERT ON otel.*, SELECT(TraceId, Timestamp) ON otel.otel_traces TO reflowfy_collector' > /dev/null || return 1
    log_success "ClickHouse history tables ready"
}

# ------------------------------------------------------------------------------
# Kafka topics
# ------------------------------------------------------------------------------

# Create the E2E topics if missing, and wait until they exist.
create_kafka_topics() {
    log_info "Creating Kafka topics..."
    e2e_kafka create "${E2E_TOPICS[@]}" || {
        log_error "Kafka topics were not created"
        return 1
    }
    log_success "Kafka topics created"
}

# Delete every non-internal topic (tests may auto-create more than E2E_TOPICS), wait
# until the broker has dropped them, and create the E2E topics again. A broker that
# stays up keeps every message, and the Kafka tests read from `earliest`.
reset_kafka_topics() {
    log_info "Resetting Kafka topics..."
    e2e_kafka reset "${E2E_TOPICS[@]}"
}

# ------------------------------------------------------------------------------
# Workspace
# ------------------------------------------------------------------------------

# A hash of everything the scaffolded workspace is made from: the templates and this
# file (the edits below). A workspace whose .e2e-stamp differs is out of date.
workspace_recipe_hash() {
    (
        cd "$PROJECT_ROOT" && \
        find reflowfy/templates scripts/e2e_lib.sh docker-compose.e2e-infra.yml tests/e2e/ibm_mq.mqsc -type f ! -name '*.pyc' -print0 \
            | LC_ALL=C sort -z | xargs -0 sha256sum
    ) | sha256sum | cut -c1-16
}

# `reflowfy init` into $WORKSPACE (which must not exist), then every edit both runners
# need. Leaves the shell in $WORKSPACE. Not done here (runner-specific): the reflowfy
# pin, `uv lock`, Dockerfile.base and coverage.
scaffold_workspace() {
    mkdir -p "$WORKSPACE"
    cd "$WORKSPACE" || return 1

    log_info "Running reflowfy init..."
    # --no-lock: the full run makes the lock once the reflowfy pin is relaxed; the dev
    # stack builds no service image, so it needs none.
    # --no-sync on every `uv run`: UV_PROJECT_ENVIRONMENT points at the host venv,
    # so a syncing `uv run` re-syncs it to whichever project it finds (the repo's, or
    # the workspace's with reflowfy from PyPI) and replaces what is installed there.
    uv run --no-sync python -m reflowfy.cli.main init . --name e2e_pipeline --no-lock || {
        log_error "reflowfy init failed"
        return 1
    }

    local dir file
    for dir in src/pipelines src/sources src/destinations src/transformations src/queries; do
        [ -d "$dir" ] || { log_error "Missing expected directory after init: $dir"; return 1; }
    done
    for file in src/pipelines/e2e_pipeline.py .env Dockerfile.api Dockerfile.reflow-manager \
                Dockerfile.worker docker-compose.yml pyproject.toml .dockerignore; do
        [ -f "$file" ] || { log_error "Missing expected file after init: $file"; return 1; }
    done
    log_success "Workspace initialized and verified"

    configure_workspace || return 1
    workspace_recipe_hash > .e2e-stamp
}

# The E2E edits to a freshly scaffolded workspace (cwd = $WORKSPACE).
configure_workspace() {
    log_info "Modifying docker-compose.yml for E2E..."

    # Change container names to avoid conflicts
    sed -i 's/container_name: reflowfy-/container_name: reflofy-e2e-/g' docker-compose.yml

    # Change ports to E2E ports (5432->5433, 8001->8002, 8000->8003)
    sed -i "s/'5432:5432'/'5433:5432'/g" docker-compose.yml
    sed -i "s/'8001:8001'/'8002:8001'/g" docker-compose.yml
    sed -i "s/'8000:8000'/'8003:8000'/g" docker-compose.yml
    sed -i "s/'5050:80'/'5051:80'/g" docker-compose.yml

    # The address of the database with options, in libpq's names, as a deployment on a
    # database of its own has: psycopg2 and asyncpg both have to take them.
    sed -i 's|DATABASE_URL: postgresql://\(.*\)/reflowfy$|&?sslmode=prefer\&connect_timeout=10\&application_name=e2e\&keepalives=1|' docker-compose.yml

    # Add environment variables for E2E test sources (elasticsearch, sql, mock servers)
    sed -i '/EXECUTION_MODE: local/a\      ELASTICSEARCH_URL: http://reflofy-e2e-elasticsearch:9200\n      SQL_CONNECTION_URL: postgresql://reflowfy:reflowfy@postgres:5432/reflowfy\n      MOCK_HTTP_URL: http://reflofy-e2e-mock-http:8091/webhook\n      MOCK_API_URL: http://reflofy-e2e-mock-api:8092\n      DLQ_POLL_INTERVAL_SECONDS: 5\n      PIPELINE_SCHEDULER_POLL_INTERVAL_SECONDS: 2\n      RECORD_RATE_PARK_SECONDS: 10' docker-compose.yml

    # Ship logs to the e2e Elasticsearch so the observability suite can assert on them.
    # The generated docker-compose.yml forwards these from .env via ${VAR} interpolation,
    # so we set them in .env rather than as compose keys (avoids duplicate-key errors).
    printf '\nLOG_DESTINATION=elastic\nELASTIC_LOG_URL=http://reflofy-e2e-elasticsearch:9200\n' >> .env
    # Trace as production does: the services export their spans to the collector, which
    # writes them to ClickHouse and (tests/e2e/otel-collector.e2e.yaml) to the mock HTTP
    # server's OTLP receiver (/v1/traces); log lines carry trace.id.
    printf 'OTEL_EXPORTER_OTLP_ENDPOINT=http://reflofy-e2e-otel-collector:4318\n' >> .env
    printf 'OTLP_TOKEN=e2e-token\nTELEMETRY_ENABLED=true\n' >> .env
    # No Kibana runs: the console only builds links to it.
    printf 'KIBANA_URL=https://kibana.e2e.invalid\n' >> .env
    # Half of the ordinary jobs' traces, so the tests see kept and dropped ones; a
    # job of 5 s or more is always kept, and one with more than 20 sends drops spans.
    printf 'REFLOWFY_TRACE_SAMPLE_RATIO=0.5\nREFLOWFY_TRACE_SLOW_JOB_SECONDS=5\n' >> .env
    printf 'REFLOWFY_TRACE_MAX_BUFFERED_SPANS=20\n' >> .env
    # Copy history to the e2e ClickHouse (init_clickhouse makes its tables), every
    # second so a test reads a run's history moments after it ends.
    printf 'ANALYTICS_ENABLED=true\nCLICKHOUSE_URL=http://reflofy-e2e-clickhouse:8123\n' >> .env
    printf 'CLICKHOUSE_PASSWORD=%s\nANALYTICS_SYNC_INTERVAL_SECONDS=1\n' "$E2E_CLICKHOUSE_PASSWORD" >> .env
    printf 'CLICKHOUSE_QUERY_USER=reflowfy_reader\nCLICKHOUSE_QUERY_PASSWORD=%s\n' "$E2E_CLICKHOUSE_PASSWORD" >> .env

    # What the test pipelines read with secret(): compose gives it to the services
    printf 'E2E_PIPELINE_TOKEN=e2e-own-token\n' > .env.pipelines

    # IBM MQ: a key and a self-signed certificate for the queue manager's TLS channel. The
    # client shows the same one (its channel asks), so one file is its key and its trust.
    log_info "Making the IBM MQ test certificate..."
    mkdir -p ibm-mq-pki
    openssl req -x509 -newkey rsa:2048 -nodes -days 365 -subj "/CN=reflofy-e2e-ibm-mq" \
        -keyout ibm-mq-pki/tls.key -out ibm-mq-pki/tls.crt 2> /dev/null || return 1
    chmod 644 ibm-mq-pki/tls.key  # the image's own user reads it
    printf 'E2E_IBM_MQ_CONN_NAME=reflofy-e2e-ibm-mq(1414)\nE2E_IBM_MQ_CLIENT_P12=%s\n' "$(
        openssl pkcs12 -export -inkey ibm-mq-pki/tls.key -in ibm-mq-pki/tls.crt -name reflowfy \
            -passout pass:e2e-trust | base64 | tr -d '\n'
    )" >> .env.pipelines

    # Point Kafka to the internal e2e-kafka container
    sed -i "s|KAFKA_BOOTSTRAP_SERVERS: 'ignored:9092'|KAFKA_BOOTSTRAP_SERVERS: 'reflofy-e2e-kafka:29092'|g" docker-compose.yml

    # Change PIPELINE_MODULE to load E2E test pipelines
    sed -i 's/PIPELINE_MODULE: .*/PIPELINE_MODULE: tests.e2e.test_pipelines/g' docker-compose.yml

    # Modify Dockerfiles to also COPY tests folder for E2E pipeline module
    log_info "Adding tests folder to Dockerfiles..."
    local dockerfile
    for dockerfile in Dockerfile.api Dockerfile.reflow-manager Dockerfile.worker; do
        sed -i 's|COPY src/ src/|COPY src/ src/\nCOPY tests/ tests/|' "$dockerfile"
    done

    # Copy E2E test pipelines to pipelines/ folder
    log_info "Copying E2E test pipelines..."
    cp -r "$PROJECT_ROOT/tests/e2e/test_pipelines/"* src/pipelines/ || true

    # Copy tests folder for mock servers and test pipelines
    cp -r "$PROJECT_ROOT/tests" .

    # Copy E2E infrastructure compose file
    cp "$PROJECT_ROOT/docker-compose.e2e-infra.yml" .

    # The infra compose creates the network "e2e_workspace_reflowfy-network"; the
    # workspace compose joins it as an external network.
    sed -i '/^networks:/,/^volumes:/{
  /driver: bridge/c\    name: e2e_workspace_reflowfy-network\n    external: true
}' docker-compose.yml

    log_success "Workspace configured for E2E"
}

# ------------------------------------------------------------------------------
# Test data and environment
# ------------------------------------------------------------------------------

# Run from $PROJECT_ROOT. Both scripts drop and recreate their data first.
seed_test_data() {
    log_info "Initializing test data..."
    log_info "  - PostgreSQL data..."
    SQL_CONNECTION_URL="postgresql://reflowfy:reflowfy@localhost:5433/reflowfy" \
        uv run --no-sync python tests/e2e/sources/init_sql_test_data.py || log_warning "Failed to init SQL data"
    log_info "  - Elasticsearch data..."
    ELASTICSEARCH_URL="$E2E_ES_URL" \
        uv run --no-sync python tests/e2e/sources/init_elastic_test_data.py || log_warning "Failed to init Elastic data"
}

# What the host-side tests read to reach the services.
export_test_env() {
    export E2E_CLICKHOUSE_URL E2E_CLICKHOUSE_PASSWORD
    export SQL_CONNECTION_URL="postgresql://reflowfy:reflowfy@localhost:5433/reflowfy"
    export ELASTICSEARCH_URL="$E2E_ES_URL"
    # Kafka SASL config for tests running on the host
    export E2E_KAFKA_SERVERS="localhost:9095"
    export KAFKA_SECURITY_PROTOCOL="SASL_PLAINTEXT"
    export KAFKA_SASL_MECHANISM="PLAIN"
    export KAFKA_SASL_USERNAME="admin"
    export KAFKA_SASL_PASSWORD="admin-secret"
}

# Test paths for a suite name shared by both runners; prints nothing for an unknown name.
suite_paths() {
    case $1 in
        sources) echo "tests/e2e/sources/" ;;
        destinations) echo "tests/e2e/destinations/" ;;
        dx) echo "tests/e2e/test_auto_registration.py tests/e2e/test_decorator_components.py" ;;
        schedule) echo "tests/e2e/test_schedule.py tests/e2e/test_worker_content_dedup.py" ;;
        cli) echo "tests/e2e/cli/" ;;
        all) echo "tests/e2e/" ;;
    esac
}
