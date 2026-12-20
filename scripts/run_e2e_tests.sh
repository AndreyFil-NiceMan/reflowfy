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
#   ./scripts/run_e2e_tests.sh --test-file tests/e2e/test_runtime_params_flow.py  # Run specific file(s); repeat --test-file for more, one stack for all
#
# Prints how long each step took at the end; E2E_TIMINGS_FILE=<path> also appends
# them as tab-separated lines. For the edit-and-rerun loop, see scripts/e2e_dev.sh
# (a stack that stays up; this script always starts from scratch).
# ==============================================================================

set -e

# Configuration
PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
WORKSPACE="$PROJECT_ROOT/e2e_workspace"
DIST_DIR="$PROJECT_ROOT/dist"

# shellcheck source=scripts/e2e_lib.sh
source "$PROJECT_ROOT/scripts/e2e_lib.sh"

# Parse arguments
TEST_SUITE="all"
TEST_FILES=()  # --test-file, once per file: all of them in one stack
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
                TEST_FILES+=("$arg")
            fi
            ;;
    esac
    prev_arg="$arg"
done

cleanup() {
    timer_start "teardown"
    log_info "Cleaning up..."

    if [ "$KEEP_DOCKER" = true ]; then
        log_warning "Skipping Docker teardown (--keep-docker). Services are still running."
        log_info "  To stop manually: cd $WORKSPACE && docker compose down --remove-orphans"
        log_info "  And: cd $WORKSPACE && docker compose -f docker-compose.e2e-infra.yml down --remove-orphans"
        log_info "Removing dist folder only (keeping workspace)..."
        rm -rf "$DIST_DIR"
        restore_dev_env
        log_success "Cleanup complete (Docker left running)"
        timer_report "run_e2e_tests"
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
    timer_report "run_e2e_tests"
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

# ==============================================================================
# Main Script
# ==============================================================================

echo ""
echo "=============================================="
echo "  Reflofy E2E Test Runner (CLI Integration)"
echo "=============================================="
echo ""

cd "$PROJECT_ROOT"

timer_start "preflight"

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
    docker_preflight || exit 1
fi

# Clean dist. Also clean setuptools' build/ staging dir: `python -m build`
# reuses it across invocations, and build_py skips re-copying a source file
# whose staged copy has an equal/newer mtime — so a build/ left over from an
# earlier invocation (manual or a prior run of this script) can silently ship
# stale source into the wheel this run installs, with dist/ looking clean.
rm -rf "$DIST_DIR"
rm -rf "$PROJECT_ROOT/build"
rm -rf "$WORKSPACE"

timer_start "build ui"
# The wheel carries the web console (reflowfy/ui_dist), which the API serves at /ui and
# tests/e2e/test_ui_gateway.py checks. Needs npm (Node 20.19+ or 22.12+).
log_info "Building the web console..."
"$PROJECT_ROOT/scripts/build_ui.sh" || {
    log_error "Failed to build the web console (scripts/build_ui.sh); it needs npm"
    exit 1
}

timer_start "build wheel"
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

timer_start "install wheel on host"
log_info "Installing $WHEEL_FILE..."
uv pip install --force-reinstall "$WHEEL_FILE" || {
    log_error "Failed to install package"
    exit 1
}
log_info "Installing test dependencies..."
uv pip install "pytest-asyncio>=0.21.0" "pytest-xdist>=3.5.0" || {
    log_error "Failed to install pytest-asyncio / pytest-xdist"
    exit 1
}
log_success "Reflowfy installed successfully"

# Step 1: Initialize Workspace
timer_start "scaffold workspace"
log_info "Step 1: Initializing E2E Workspace..."
# reflowfy init + the compose / Dockerfile / tests edits shared with e2e_dev.sh.
# Leaves the shell in $WORKSPACE.
scaffold_workspace || exit 1

# Step 2: Configure for E2E Testing
timer_start "configure workspace (base Dockerfile, uv lock)"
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
uv export --project "$PROJECT_ROOT" --frozen --no-dev --extra clickhouse --no-emit-project --no-hashes \
    --no-header --quiet -o e2e-requirements.txt || {
    log_error "uv export failed (is uv.lock in sync with pyproject.toml?)"
    exit 1
}
# s3_source's optional dependency: the S3 tests read from the e2e-s3 server.
echo "boto3>=1.34.0" >> e2e-requirements.txt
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
# In local mode the manager runs jobs in-process, and the JobStore's SQLAlchemy async
# engine switches greenlets: without greenlet here the tracer's frame stack falls out
# of step at the first switch and the rest of that thread is recorded wrong or not at
# all (lines that ran, e.g. a run thread's hand-over, read as never reached).
concurrency = thread,greenlet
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
log_success "Workspace configured for E2E (full run)"

# Step 3: Run Services
if [ "$SKIP_DOCKER" = false ]; then
    log_info "Step 3: Starting Services..."
    ensure_workspace

    # Clean up any leftover containers/networks from previous runs. -v drops the
    # app's Postgres volume too: it is named (e2e_workspace_postgres_data), so it
    # outlived each run, and the manager resumed the previous run's unfinished
    # executions at startup — their records landed in this run's mock sinks.
    timer_start "remove previous stack"
    log_info "Cleaning up previous E2E state..."
    docker compose down --remove-orphans -v 2>/dev/null || true
    docker compose -f docker-compose.e2e-infra.yml down --remove-orphans 2>/dev/null || true
    docker network rm e2e_workspace_reflowfy-network 2>/dev/null || true

    # Build the local base image FIRST — every service builds FROM it, and the mock
    # servers run it as is.
    timer_start "build base image"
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
    timer_start "start infrastructure (no wait)"
    log_info "Starting E2E test infrastructure..."
    ensure_workspace
    docker compose -f docker-compose.e2e-infra.yml up -d || {
        log_error "E2E infrastructure startup failed"
        exit 1
    }

    timer_start "ClickHouse tables"
    init_clickhouse --fresh || exit 1

    # Build the app images once, with the layer cache. Every image layer that matters
    # is keyed on its content (the new base image, src/, tests/), so a cached build
    # cannot ship stale code. `reflowfy run --build` would rebuild everything with
    # --no-cache, and this step used to also rebuild reflow-manager with --no-cache
    # before it: three builds per run where one does.
    timer_start "build service images"
    log_info "Building Reflowfy service images..."
    ensure_workspace
    docker compose build || {
        log_error "Service image build failed"
        exit 1
    }

    # Start the app (Postgres, manager, API) in the background: `compose up -d` waits
    # for the healthchecks it depends on, which overlaps the Kafka wait below. In
    # local mode the services do not need Kafka to start.
    timer_start "start app + wait for Kafka"
    log_info "Starting main Reflowfy services..."
    ensure_workspace
    uv run --no-sync python -m reflowfy.cli.main run --detach &
    RUN_PID=$!

    # Kafka must be up before the topics can be created (the tests need them, the
    # services do not).
    wait_for_kafka 120 || exit 1

    timer_start "create Kafka topics"
    create_kafka_topics || exit 1

    timer_start "wait for app + services"
    wait "$RUN_PID" || {
        log_error "reflowfy run failed"
        exit 1
    }

    # Wait for services
    log_info "Waiting for services to be healthy..."

    wait_for_postgres || exit 1
    wait_for_stack || exit 1

    timer_start "seed test data"
    seed_test_data
    export_test_env

else
    log_warning "Skipping Docker Start (--no-docker)"
fi

# Step 4: Run Tests
timer_start "tests"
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

if [ "${#TEST_FILES[@]}" -gt 0 ]; then
    TEST_PATHS=("${TEST_FILES[@]}")
else
    # cli: the reflowfy executable in a scaffolded project, against these services
    # (Kafka, the mock API, Elasticsearch, Postgres), plus build / run on
    # e2e_workspace. No-service CLI tests are tests/cli (run on every PR).
    read -r -a TEST_PATHS <<< "$(suite_paths "$TEST_SUITE")"
fi
# The e2e-s3 server (moto), as the tests reach it and as the services do.
export E2E_S3_ENDPOINT="${E2E_S3_ENDPOINT:-http://localhost:5005}"
export E2E_S3_INTERNAL_ENDPOINT="${E2E_S3_INTERNAL_ENDPOINT:-http://reflofy-e2e-s3:5000}"
# In three phases, as `e2e_dev.sh test` (markers in tests/e2e/conftest.py): in parallel,
# one xdist group per file or shared resource; then the tests that count the mock
# /webhook, which everything else writes to; then the few that restart or replace a
# service. Serially the tests took ~520 s of a ~590 s run.
# One junit report and one coverage file per phase, so a phase does not overwrite the
# one before; the reports are merged into the --junitxml PYTEST_ADDOPTS names (the
# feature gate's), and coverage combines every .coverage.* in E2E_COVERAGE_DIR.
JUNIT_TARGET=""
if [[ "${PYTEST_ADDOPTS:-}" =~ --junitxml=([^[:space:]]+) ]]; then
    JUNIT_TARGET="${BASH_REMATCH[1]}"
fi
PHASE_DIR=$(mktemp -d)
TEST_EXIT_CODE=0
run_phase() {  # run_phase <n> <pytest args...>; no test selected (exit 5) is not a failure
    local n=$1 code=0
    shift
    local extra=()
    [ -n "$JUNIT_TARGET" ] && extra+=("--junitxml=$PHASE_DIR/phase$n.xml")
    if [ -n "${E2E_COVERAGE_DIR:-}" ]; then
        COVERAGE_FILE="$E2E_COVERAGE_DIR/.coverage.host.phase$n" \
            pytest "${TEST_PATHS[@]}" "$@" "${extra[@]}" -v --tb=short -ra || code=$?
    else
        pytest "${TEST_PATHS[@]}" "$@" "${extra[@]}" -v --tb=short -ra || code=$?
    fi
    if [ $code -ne 0 ] && [ $code -ne 5 ]; then
        TEST_EXIT_CODE=$code
    fi
}
run_phase 1 -m "not serial and not webhook_reader" -n "${E2E_XDIST:-6}" --dist loadgroup
run_phase 2 -m webhook_reader
run_phase 3 -m serial
if [ -n "$JUNIT_TARGET" ]; then
    python3 - "$JUNIT_TARGET" "$PHASE_DIR"/phase*.xml <<'PYEOF'
import sys
import xml.etree.ElementTree as ET

target, parts = sys.argv[1], sys.argv[2:]
merged = ET.Element("testsuites")
for part in parts:
    try:
        root = ET.parse(part).getroot()
    except (OSError, ET.ParseError):  # a phase that selected no test may write none
        continue
    if part.endswith("phase1.xml"):
        # --dist loadgroup appends the test's xdist group to its name
        # ("test_x@test_file.py"); a group name holds no "@". Names as a serial run
        # reports them, which is what the feature gate matches.
        for case in root.iter("testcase"):
            case.set("name", case.get("name", "").rsplit("@", 1)[0])
    merged.extend(root if root.tag == "testsuites" else [root])
ET.ElementTree(merged).write(target, encoding="utf-8", xml_declaration=True)
PYEOF
fi
rm -rf "$PHASE_DIR"

if [ $TEST_EXIT_CODE -eq 0 ]; then
    log_success "All E2E tests passed!"
else
    log_error "Some E2E tests failed (exit code: $TEST_EXIT_CODE)"
fi

exit $TEST_EXIT_CODE
