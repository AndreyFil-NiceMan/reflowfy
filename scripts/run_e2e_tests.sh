#!/bin/bash
# ==============================================================================
# Reflofy E2E Test Runner
#
# Builds the package, installs it, starts services via CLI, and runs E2E tests.
#
# Usage:
#   ./scripts/run_e2e_tests.sh              # Run all E2E tests
#   ./scripts/run_e2e_tests.sh sources      # Run only source tests
#   ./scripts/run_e2e_tests.sh destinations # Run only destination tests
#   ./scripts/run_e2e_tests.sh dx           # Run only Developer Experience tests
#   ./scripts/run_e2e_tests.sh cli          # Run only the real-CLI suite (tests/e2e/cli)
#   ./scripts/run_e2e_tests.sh schedule     # Run only pipeline schedule tests
#   ./scripts/run_e2e_tests.sh --no-docker  # Skip services start (assume running)
#   ./scripts/run_e2e_tests.sh --keep-docker # Keep Docker running after tests finish
#   ./scripts/run_e2e_tests.sh --test-file tests/e2e/test_runtime_params_flow.py  # Run specific file
# ==============================================================================

set -e

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Configuration
PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
WORKSPACE="$PROJECT_ROOT/e2e_workspace"
DIST_DIR="$PROJECT_ROOT/dist"

# Pin every uv command to THIS project's venv.
#
# The run cd's into $WORKSPACE, which has no pyproject.toml, so uv searches
# upward for one. If this checkout is nested inside another project — a git
# worktree under .claude/worktrees/ is exactly that — uv finds the OUTER
# pyproject.toml and installs the built wheel into the outer project's venv,
# silently replacing its dependencies. Naming the environment explicitly stops
# the search from ever mattering.
export UV_PROJECT_ENVIRONMENT="$PROJECT_ROOT/.venv"
# `uv pip` ignores UV_PROJECT_ENVIRONMENT: it resolves VIRTUAL_ENV first, then
# searches cwd and its parents for a .venv. `uv pip install --force-reinstall`
# on the built wheel is the call that rewrites dependencies, so it needs the
# same pin or the upward search is back.
export VIRTUAL_ENV="$PROJECT_ROOT/.venv"
# Step 4 invokes `pytest` bare, which otherwise requires the caller to have
# activated a venv first. Putting this venv's bin on PATH is what activation
# does, so the run works from any shell and always uses the interpreter the
# wheel was just installed into.
export PATH="$PROJECT_ROOT/.venv/bin:$PATH"

# Parse arguments
TEST_SUITE="all"
TEST_FILE=""
SKIP_DOCKER=false
KEEP_DOCKER=false

prev_arg=""
for arg in "$@"; do
    case $arg in
        sources)
            TEST_SUITE="sources"
            ;;
        destinations)
            TEST_SUITE="destinations"
            ;;
        dx)
            TEST_SUITE="dx"
            ;;
        schedule)
            TEST_SUITE="schedule"
            ;;
        cli)
            TEST_SUITE="cli"
            ;;
        all)
             TEST_SUITE="all"
             ;;
        --no-docker)
            SKIP_DOCKER=true
            ;;
        --keep-docker)
            KEEP_DOCKER=true
            ;;
        --test-file)
            ;;
        *)
            if [ "$prev_arg" = "--test-file" ]; then
                TEST_FILE="$arg"
            fi
            ;;
    esac
    prev_arg="$arg"
done

# Functions
log_info() {
    echo -e "${BLUE}[INFO]${NC} $1"
}

log_success() {
    echo -e "${GREEN}[SUCCESS]${NC} $1"
}

log_warning() {
    echo -e "${YELLOW}[WARNING]${NC} $1"
}

log_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

cleanup() {
    log_info "Cleaning up..."

    if [ "$KEEP_DOCKER" = true ]; then
        log_warning "Skipping Docker teardown (--keep-docker). Services are still running."
        log_info "  To stop manually: cd $WORKSPACE && docker compose down --remove-orphans"
        log_info "  And: cd $WORKSPACE && docker compose -f docker-compose.e2e-infra.yml down --remove-orphans"
        log_info "Removing dist folder only (keeping workspace)..."
        rm -rf "$DIST_DIR"
        restore_dev_env
        log_success "Cleanup complete (Docker left running)"
        return
    fi

    if [ "$SKIP_DOCKER" = false ]; then
        if [ -d "$WORKSPACE" ]; then
            log_info "Stopping Docker Compose services..."
            (cd "$WORKSPACE" && docker compose down --remove-orphans 2>/dev/null || true)
            (cd "$WORKSPACE" && docker compose -f docker-compose.e2e-infra.yml down --remove-orphans 2>/dev/null || true)
        fi
    fi

    log_info "Removing workspace and dist folders..."
    rm -rf "$WORKSPACE"
    rm -rf "$DIST_DIR"

    restore_dev_env

    log_success "Cleanup complete"
}

# The run installs the built wheel into this project's venv with
# --force-reinstall, which resolves only the wheel's runtime dependencies and
# so drops dev-only ones (opentelemetry-sdk, for instance). Without this, a
# perfectly good `uv run pytest tests/unit/` fails with ModuleNotFoundError
# right after an E2E run, and the cause is nowhere near the symptom.
restore_dev_env() {
    log_info "Restoring dev dependencies (the wheel install replaced them)..."
    uv sync --all-extras --quiet 2>/dev/null || log_warning "uv sync failed; run 'uv sync --all-extras' by hand"
}

ensure_workspace() {
    # Re-resolve CWD to the CURRENT inode of $WORKSPACE before any docker /
    # reflowfy call. If the dir was deleted+recreated (e.g. by an overlapping
    # run or an interrupted run's EXIT trap), the shell keeps pointing at the
    # old unlinked inode and docker fails os.Getwd() -> "getwd: no such file or
    # directory". Re-cd grabs the live inode; hard-fail if it is truly gone.
    cd "$WORKSPACE" 2>/dev/null || {
        log_error "Workspace $WORKSPACE is missing (concurrent/interrupted E2E run?). Aborting."
        exit 1
    }
}

# Prevent overlapping runs: a second invocation's startup `rm -rf $WORKSPACE`
# would unlink the CWD of a run already in progress, which is exactly what
# produces the getwd error. Acquire an exclusive lock BEFORE arming the EXIT
# trap so a lock failure cannot trigger cleanup of the other run's workspace.
LOCKFILE="$PROJECT_ROOT/.e2e_workspace.lock"
exec 200>"$LOCKFILE"
if ! flock -n 200; then
    log_error "Another E2E run holds $LOCKFILE. Refusing to start (would corrupt its workspace)."
    exit 1
fi

trap cleanup EXIT

wait_for_service() {
    local url=$1
    local name=$2
    local max_wait=${3:-60}

    log_info "Waiting for $name at $url..."

    # A deadline rather than a sum of sleeps, and a short sleep: the services come up
    # while other steps run, so most of these checks pass on the first try or soon after.
    local deadline=$((SECONDS + max_wait))
    while [ $SECONDS -lt $deadline ]; do
        if curl -sf "$url" > /dev/null 2>&1; then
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

wait_for_kafka() {
    local max_wait=${1:-90}
    log_info "Waiting for Kafka to be healthy..."

    # Each probe starts a JVM (~2 s), so the probe itself is the pacing.
    local deadline=$((SECONDS + max_wait))
    while [ $SECONDS -lt $deadline ]; do
        if docker exec reflofy-e2e-kafka kafka-topics --list --bootstrap-server localhost:29092 > /dev/null 2>&1; then
            log_success "Kafka is ready"
            return 0
        fi
        sleep 1
        echo -n "."
    done
    echo ""

    log_error "Kafka not ready after ${max_wait}s"
    log_info "Kafka logs:"
    docker logs reflofy-e2e-kafka 2>&1 | tail -30
    return 1
}

# ==============================================================================
# Main Script
# ==============================================================================

echo ""
echo "=============================================="
echo "  Reflofy E2E Test Runner (CLI Integration)"
echo "=============================================="
echo ""

cd "$PROJECT_ROOT"

# Step 0: Build and Install Package
log_info "Step 0: Building and Installing Reflowfy..."

if ! command -v uv &> /dev/null; then
    log_error "uv could not be found"
    exit 1
fi

# Fail fast on a Docker daemon that cannot start containers. Without this the
# run builds a wheel and scaffolds a whole workspace before dying inside the
# first `docker build`, several minutes from the actual cause.
if [ "$SKIP_DOCKER" = false ] && command -v docker &> /dev/null; then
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
        exit 1
    fi
fi

# Clean dist. Also clean setuptools' build/ staging dir: `python -m build`
# reuses it across invocations, and build_py skips re-copying a source file
# whose staged copy has an equal/newer mtime — so a build/ left over from an
# earlier invocation (manual or a prior run of this script) can silently ship
# stale source into the wheel this run installs, with dist/ looking clean.
rm -rf "$DIST_DIR"
rm -rf "$PROJECT_ROOT/build"
rm -rf "$WORKSPACE"

# Build package
log_info "Building package..."
# `build` lives in the dev extra: a bare `uv run` syncs the venv without it. Install
# the dependencies from wheels only (--no-build: no package's setup code runs here),
# then build without syncing again.
uv sync --extra dev --no-install-project --no-build --inexact && \
uv run --no-sync --no-build python -m build || {
    log_error "Failed to build package. Make sure 'build' is installed (uv pip install build)"
    exit 1
}

# Install wheel
WHEEL_FILE=$(find "$DIST_DIR" -name "*.whl" | head -n 1)
if [ -z "$WHEEL_FILE" ]; then
    log_error "No wheel file found in $DIST_DIR"
    exit 1
fi

log_info "Installing $WHEEL_FILE..."
uv pip install --force-reinstall "$WHEEL_FILE" || {
    log_error "Failed to install package"
    exit 1
}
log_info "Installing test dependencies..."
uv pip install "pytest-asyncio>=0.21.0" || {
    log_error "Failed to install pytest-asyncio"
    exit 1
}
log_success "Reflowfy installed successfully"

# Step 1: Initialize Workspace
log_info "Step 1: Initializing E2E Workspace..."

mkdir -p "$WORKSPACE"
cd "$WORKSPACE"

# Run reflowfy init
log_info "Running reflowfy init..."
# --no-lock: the lock is made below, once the reflowfy pin is relaxed.
# --no-sync on every `uv run` from here: UV_PROJECT_ENVIRONMENT points at this repo's
# .venv, so a syncing `uv run` re-syncs it to whichever project it finds (the repo's,
# or the workspace's with reflowfy from PyPI) and replaces the wheel just installed:
# the host-side tests (tests/e2e/cli) then ran PyPI's reflowfy, not this checkout.
uv run --no-sync python -m reflowfy.cli.main init . --name e2e_pipeline --no-lock || {
    log_error "reflowfy init failed"
    exit 1
}

# Verify files and directories exist
REQUIRED_DIRS=("src/pipelines" "src/sources" "src/destinations" "src/transformations" "src/queries")
for dir in "${REQUIRED_DIRS[@]}"; do
    if [ ! -d "$dir" ]; then
        log_error "Missing expected directory after init: $dir"
        exit 1
    fi
done

REQUIRED_FILES=("src/pipelines/e2e_pipeline.py" ".env" "Dockerfile.api" "Dockerfile.reflow-manager" "Dockerfile.worker" "docker-compose.yml" "pyproject.toml" ".dockerignore")
for file in "${REQUIRED_FILES[@]}"; do
    if [ ! -f "$file" ]; then
        log_error "Missing expected file after init: $file"
        exit 1
    fi
done
log_success "Workspace initialized and verified"

# Step 2: Configure for E2E Testing
log_info "Step 2: Configuring Workspace for E2E..."

# Copy the wheel to workspace
WHEEL_FILENAME=$(basename "$WHEEL_FILE")
cp "$WHEEL_FILE" .

# Build a LOCAL reflowfy base image from the repo's Dockerfile.base, installing
# the freshly built wheel. The published base carries released reflowfy, not the
# code under test, so E2E must bake the wheel into a local base instead. The
# service images (api/reflow-manager/worker) build FROM this local base.
export REFLOWFY_BASE_IMAGE=reflowfy-base:local
log_info "Preparing local reflowfy base image (Dockerfile.base + local wheel)..."
cp "$PROJECT_ROOT/Dockerfile.base" .
# Swap the PyPI install for the local wheel (matches the templated RUN line).
#
# reflowfy's dependencies go in a layer of their own, from the repo's uv.lock, BEFORE
# the wheel is copied in. The wheel is new on every run, so with one combined layer
# every run reinstalled and byte-compiled every dependency; now that layer is cached
# until uv.lock changes and only the wheel itself is installed per run. The wheel is
# installed with its dependencies resolved (not --no-deps), so a requirement the lock
# does not satisfy is still installed rather than silently missing.
uv export --project "$PROJECT_ROOT" --frozen --no-dev --no-emit-project --no-hashes \
    --no-header --quiet -o e2e-requirements.txt || {
    log_error "uv export failed (is uv.lock in sync with pyproject.toml?)"
    exit 1
}
sed -i "s|^RUN \(.*\)uv pip install \"reflowfy.*|COPY e2e-requirements.txt /tmp/e2e-requirements.txt\nRUN \1uv pip install -r /tmp/e2e-requirements.txt\nCOPY $WHEEL_FILENAME /tmp/$WHEEL_FILENAME\nRUN \1uv pip install /tmp/$WHEEL_FILENAME|" Dockerfile.base
grep -q "uv pip install /tmp/$WHEEL_FILENAME" Dockerfile.base || {
    log_error "Could not point Dockerfile.base at the local wheel (install line changed?)"
    exit 1
}
log_success "  Dockerfile.base prepared for local wheel"

# E2E coverage (opt in: E2E_COVERAGE_DIR=<absolute host dir>, used by
# scripts/feature_gate.py run e2e). The base image gets the same coverage as the
# host; coverage >= 7.7 installs a .pth that starts it in every Python process
# when COVERAGE_PROCESS_START is set (verified with the API service); the
# services write their data to the mounted dir and flush it when `docker compose
# down` stops them. Host-side pytest records into the same dir.
if [ -n "${E2E_COVERAGE_DIR:-}" ]; then
    mkdir -p "$E2E_COVERAGE_DIR" && chmod 777 "$E2E_COVERAGE_DIR"
    COVERAGE_VERSION=$(cd "$PROJECT_ROOT" && uv run --no-sync python -c "import coverage; print(coverage.__version__)")
    cat >> Dockerfile.base <<COVEOF
RUN uv pip install "coverage==$COVERAGE_VERSION"
COVEOF
    cat > "$E2E_COVERAGE_DIR/.coveragerc" <<'COVEOF'
[run]
data_file = /cov/.coverage
parallel = true
branch = true
source = reflowfy
sigterm = true
COVEOF
    log_success "  E2E coverage on: data in $E2E_COVERAGE_DIR"
fi

# The service images `uv sync --locked` the project's uv.lock. The scaffold pins
# reflowfy>=<version under test>, which may not be on PyPI yet; relax it before
# locking. reflowfy itself comes from the base image (the local wheel), not the lock.
sed -i 's|"reflowfy>=[^"]*"|"reflowfy"|' pyproject.toml
log_info "Locking the workspace project (uv lock)..."
uv lock --directory "$WORKSPACE" || {
    log_error "uv lock failed in the E2E workspace"
    exit 1
}
log_success "  uv.lock created"

# Modify docker-compose.yml for E2E testing (different ports, container names, env vars)
log_info "Modifying docker-compose.yml for E2E..."

# Change container names to avoid conflicts
sed -i 's/container_name: reflowfy-/container_name: reflofy-e2e-/g' docker-compose.yml

# Change ports to E2E ports (5432->5433, 8001->8002, 8000->8003)
sed -i "s/'5432:5432'/'5433:5432'/g" docker-compose.yml
sed -i "s/'8001:8001'/'8002:8001'/g" docker-compose.yml
sed -i "s/'8000:8000'/'8003:8000'/g" docker-compose.yml
sed -i "s/'5050:80'/'5051:80'/g" docker-compose.yml

# Add environment variables for E2E test sources (elasticsearch, sql, mock servers)
sed -i '/EXECUTION_MODE: local/a\      ELASTICSEARCH_URL: http://reflofy-e2e-elasticsearch:9200\n      SQL_CONNECTION_URL: postgresql://reflowfy:reflowfy@postgres:5432/reflowfy\n      MOCK_HTTP_URL: http://reflofy-e2e-mock-http:8091/webhook\n      MOCK_API_URL: http://reflofy-e2e-mock-api:8092\n      DLQ_POLL_INTERVAL_SECONDS: 5\n      PIPELINE_SCHEDULER_POLL_INTERVAL_SECONDS: 2' docker-compose.yml

# Ship logs to the e2e Elasticsearch so the observability suite can assert on them.
# The generated docker-compose.yml forwards these from .env via ${VAR} interpolation,
# so we set them in .env rather than as compose keys (avoids duplicate-key errors).
printf '\nLOG_DESTINATION=elastic\nELASTIC_LOG_URL=http://reflofy-e2e-elasticsearch:9200\n' >> .env

# Point Kafka to the internal e2e-kafka container
sed -i "s|KAFKA_BOOTSTRAP_SERVERS: 'ignored:9092'|KAFKA_BOOTSTRAP_SERVERS: 'reflofy-e2e-kafka:29092'|g" docker-compose.yml

# Change PIPELINE_MODULE to load E2E test pipelines
sed -i 's/PIPELINE_MODULE: pipelines/PIPELINE_MODULE: tests.e2e.test_pipelines/g' docker-compose.yml

# Modify Dockerfiles to also COPY tests folder for E2E pipeline module
log_info "Adding tests folder to Dockerfiles..."
for dockerfile in Dockerfile.api Dockerfile.reflow-manager Dockerfile.worker; do
    # Add COPY tests after COPY src
    sed -i 's|COPY src/ src/|COPY src/ src/\nCOPY tests/ tests/|' "$dockerfile"
done

# Copy E2E test pipelines to pipelines/ folder
log_info "Copying E2E test pipelines..."
cp -r "$PROJECT_ROOT/tests/e2e/test_pipelines/"* src/pipelines/ || true

# Copy tests folder for mock servers and test pipelines
cp -r "$PROJECT_ROOT/tests" .

# Copy E2E infrastructure compose file
cp "$PROJECT_ROOT/docker-compose.e2e-infra.yml" .

# Make the workspace docker compose use the same network name as infra
# The infra compose creates "e2e_workspace_reflowfy-network" with driver: bridge.
# The workspace compose uses "reflowfy-network" which docker compose names as
# "<project>_reflowfy-network" = "e2e_workspace_reflowfy-network". These match!
# But to be safe, let's use external: true pointing to the infra-created network.
sed -i '/^networks:/,/^volumes:/{
  /driver: bridge/c\    name: e2e_workspace_reflowfy-network\n    external: true
}' docker-compose.yml

if [ -n "${E2E_COVERAGE_DIR:-}" ]; then
    cat > docker-compose.override.yml <<COVEOF
services:
  reflow-manager:
    environment:
      COVERAGE_PROCESS_START: /cov/.coveragerc
    volumes:
      - $E2E_COVERAGE_DIR:/cov
  api:
    environment:
      COVERAGE_PROCESS_START: /cov/.coveragerc
    volumes:
      - $E2E_COVERAGE_DIR:/cov
COVEOF
fi
log_success "Workspace configured for E2E"

# Step 3: Run Services
if [ "$SKIP_DOCKER" = false ]; then
    log_info "Step 3: Starting Services..."
    ensure_workspace

    # Clean up any leftover containers/networks from previous runs. -v drops the
    # app's Postgres volume too: it is named (e2e_workspace_postgres_data), so it
    # outlived each run, and the manager resumed the previous run's unfinished
    # executions at startup — their records landed in this run's mock sinks.
    log_info "Cleaning up previous E2E state..."
    docker compose down --remove-orphans -v 2>/dev/null || true
    docker compose -f docker-compose.e2e-infra.yml down --remove-orphans 2>/dev/null || true
    docker network rm e2e_workspace_reflowfy-network 2>/dev/null || true

    # Build the local base image FIRST — every service builds FROM it, and the mock
    # servers run it as is.
    log_info "Building local reflowfy base image (${REFLOWFY_BASE_IMAGE})..."
    ensure_workspace
    # E2E_PYTHON_IMAGE / E2E_UV_IMAGE swap the base's FROM images, e.g. for a runner
    # behind a TLS-intercepting proxy (a python image that trusts its CA) or with no
    # access to ghcr.io / Docker Hub. Unset: Dockerfile.base's defaults.
    BASE_BUILD_ARGS=()
    [[ -n "${E2E_PYTHON_IMAGE:-}" ]] && BASE_BUILD_ARGS+=(--build-arg "PYTHON_IMAGE=${E2E_PYTHON_IMAGE}")
    [[ -n "${E2E_UV_IMAGE:-}" ]] && BASE_BUILD_ARGS+=(--build-arg "UV_IMAGE=${E2E_UV_IMAGE}")
    docker build ${BASE_BUILD_ARGS[@]+"${BASE_BUILD_ARGS[@]}"} -f Dockerfile.base -t "${REFLOWFY_BASE_IMAGE}" . || {
        log_error "Base image build failed"
        exit 1
    }
    log_success "Base image built"

    # Start E2E infrastructure FIRST (creates the shared network, starts Kafka, ES,
    # mocks). Nothing waits for it here: Kafka and Elasticsearch take the better part
    # of a minute to boot, and the app images build and start in that time.
    log_info "Starting E2E test infrastructure..."
    ensure_workspace
    docker compose -f docker-compose.e2e-infra.yml up -d || {
        log_error "E2E infrastructure startup failed"
        exit 1
    }

    # Build the app images once, with the layer cache. Every image layer that matters
    # is keyed on its content (the new base image, src/, tests/), so a cached build
    # cannot ship stale code. `reflowfy run --build` would rebuild everything with
    # --no-cache, and this step used to also rebuild reflow-manager with --no-cache
    # before it: three builds per run where one does.
    log_info "Building Reflowfy service images..."
    ensure_workspace
    docker compose build || {
        log_error "Service image build failed"
        exit 1
    }

    # Start the app (Postgres, manager, API) in the background: `compose up -d` waits
    # for the healthchecks it depends on, which overlaps the Kafka wait below. In
    # local mode the services do not need Kafka to start.
    log_info "Starting main Reflowfy services..."
    ensure_workspace
    uv run --no-sync python -m reflowfy.cli.main run --detach &
    RUN_PID=$!

    # Kafka must be up before the topics can be created (the tests need them, the
    # services do not).
    wait_for_kafka 120 || exit 1

    # Create Kafka topics explicitly, all in one `docker exec` and in parallel: every
    # kafka-topics call starts a JVM, and seven of them one after another took ~12 s.
    # One partition each: the concurrency test checks that concurrency=1 keeps order;
    # e2e-rd-*: one @destination(per_record=True) job writes to all three
    # (tests/e2e/destinations/test_record_destination.py).
    log_info "Creating Kafka topics..."
    E2E_TOPICS=(reflow.jobs e2e-test-destination e2e-kafka-concurrency e2e-kafka-headers
                e2e-rd-eu e2e-rd-us e2e-rd-apac e2e-cli)
    docker exec reflofy-e2e-kafka bash -c '
        for topic in "$@"; do
            kafka-topics --create --topic "$topic" --bootstrap-server localhost:29092 \
                --replication-factor 1 --partitions 1 --if-not-exists > /dev/null 2>&1 &
        done
        wait' _ "${E2E_TOPICS[@]}"
    existing_topics=$(docker exec reflofy-e2e-kafka kafka-topics --list --bootstrap-server localhost:29092 2>/dev/null)
    for topic in "${E2E_TOPICS[@]}"; do
        grep -qx "$topic" <<< "$existing_topics" || {
            log_error "Kafka topic $topic was not created"
            exit 1
        }
    done
    log_success "Kafka topics created"

    wait "$RUN_PID" || {
        log_error "reflowfy run failed"
        exit 1
    }

    # Wait for services
    log_info "Waiting for services to be healthy..."

    # Wait for PostgreSQL
    log_info "Waiting for PostgreSQL..."
    for i in $(seq 1 120); do
        if docker exec reflofy-e2e-postgres pg_isready -U reflowfy > /dev/null 2>&1; then
            log_success "PostgreSQL is ready"
            break
        fi
        if [ $i -eq 120 ]; then
            log_error "PostgreSQL not ready after 60s"
            exit 1
        fi
        sleep 0.5
    done

    wait_for_service "http://localhost:9201/_cluster/health" "Elasticsearch" 90 || exit 1
    wait_for_service "http://localhost:8002/health" "ReflowManager" 120 || exit 1

    # Wait for mock services used in E2E
    wait_for_service "http://localhost:8091/health" "Mock HTTP server" 60 || exit 1
    wait_for_service "http://localhost:8092/health" "Mock API server" 60 || {
         log_warning "Mock API server not available"
    }

    # Initialize test data
    log_info "Initializing test data..."

    log_info "  - PostgreSQL data..."
    export SQL_CONNECTION_URL="postgresql://reflowfy:reflowfy@localhost:5433/reflowfy"
    uv run --no-sync python tests/e2e/sources/init_sql_test_data.py || log_warning "Failed to init SQL data"

    log_info "  - Elasticsearch data..."
    export ELASTICSEARCH_URL="http://localhost:9201"
    uv run --no-sync python tests/e2e/sources/init_elastic_test_data.py || log_warning "Failed to init Elastic data"

    # Export Kafka SASL config for tests running on host
    export E2E_KAFKA_SERVERS="localhost:9095"
    export KAFKA_SECURITY_PROTOCOL="SASL_PLAINTEXT"
    export KAFKA_SASL_MECHANISM="PLAIN"
    export KAFKA_SASL_USERNAME="admin"
    export KAFKA_SASL_PASSWORD="admin-secret"

else
    log_warning "Skipping Docker Start (--no-docker)"
fi

# Step 4: Run Tests
log_info "Step 4: Running E2E Tests..."

# We need to run tests from the Workspace or Project Root?
# The tests usually import 'reflowfy'. Since we installed it, it works anywhere.
# But existing tests might rely on relative paths for data files.
# Let's run from PROJECT_ROOT but pointing to the running services (configured via default ports)
cd "$PROJECT_ROOT"

if [ -n "${E2E_COVERAGE_DIR:-}" ]; then
    export COVERAGE_FILE="$E2E_COVERAGE_DIR/.coverage.host"
    export PYTEST_ADDOPTS="${PYTEST_ADDOPTS:-} --cov=reflowfy --cov-branch --cov-report="
    # The CLI tests (tests/e2e/cli) run `reflowfy` as a subprocess with a clean
    # environment; tests/cli/conftest.py passes this on as COVERAGE_PROCESS_START, so
    # coverage's .pth measures each run into the same dir. Not COVERAGE_PROCESS_START
    # itself: pytest-cov already measures the pytest process.
    cat > "$E2E_COVERAGE_DIR/cli.coveragerc" <<COVEOF
[run]
data_file = $E2E_COVERAGE_DIR/.coverage
parallel = true
branch = true
source = reflowfy
COVEOF
    export E2E_CLI_COVERAGE_RCFILE="$E2E_COVERAGE_DIR/cli.coveragerc"
fi

if [ -n "$TEST_FILE" ]; then
    pytest "$TEST_FILE" -v --tb=short -ra
else
    case $TEST_SUITE in
        sources)
            pytest tests/e2e/sources/ -v --tb=short
            ;;
        destinations)
            pytest tests/e2e/destinations/ -v --tb=short -ra
            ;;
        dx)
            pytest tests/e2e/test_auto_registration.py tests/e2e/test_decorator_components.py -v --tb=short -ra
            ;;
        schedule)
            pytest tests/e2e/test_schedule.py tests/e2e/test_worker_content_dedup.py -v --tb=short -ra
            ;;
        cli)
            # The reflowfy executable in a scaffolded project, against these services
            # (Kafka, the mock API, Elasticsearch, Postgres), plus build / run on
            # e2e_workspace. No-service CLI tests are tests/cli (run on every PR).
            pytest tests/e2e/cli/ -v --tb=short -ra
            ;;
        all)
            pytest tests/e2e/ -v --tb=short -ra
            ;;
    esac
fi

TEST_EXIT_CODE=$?

if [ $TEST_EXIT_CODE -eq 0 ]; then
    log_success "All E2E tests passed!"
else
    log_error "Some E2E tests failed (exit code: $TEST_EXIT_CODE)"
fi

exit $TEST_EXIT_CODE
