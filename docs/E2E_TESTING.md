# E2E Testing Guide for Reflofy

This guide covers how to run end-to-end tests for the Reflofy framework, including source and destination connector tests.

## Quick Start

```bash
# Run all E2E tests
./scripts/run_e2e_tests.sh

# Run only source tests
./scripts/run_e2e_tests.sh sources

# Run only destination tests
./scripts/run_e2e_tests.sh destinations
```

This script will:

1. Build the Reflowfy package.
2. Install the package in the current environment (or venv).
3. Initialize a temporary test workspace.
4. Build the images once (cached) and start all services with `reflowfy run --detach`,
   while Kafka and Elasticsearch boot.
5. Run the tests.
6. Cleanup the workspace and build artifacts.

Wait loops in the tests poll every `E2E_POLL_INTERVAL` seconds (default 0.25,
`tests/e2e/polling.py`); the manager's scheduler polls every 2 s in E2E.

## Test Structure

```
tests/e2e/
├── conftest.py                 # Shared fixtures and configuration
├── sources/                    # Source connector tests
│   ├── init_elastic_test_data.py   # Initialize Elasticsearch data
│   ├── init_sql_test_data.py       # Initialize PostgreSQL data
│   ├── mock_api_server.py          # Mock API for ApiSource tests
│   ├── test_elastic_source.py      # Elasticsearch source tests
│   ├── test_sql_source.py          # SQL source tests
│   └── test_api_source.py          # API source tests
├── destinations/               # Destination connector tests
│   ├── mock_http_server.py         # Mock webhook server
│   ├── test_http_destination.py    # HTTP destination tests
│   └── test_kafka_destination.py   # Kafka destination tests
└── test_pipelines/             # Test pipeline definitions
    ├── __init__.py
    ├── elastic_source_test_pipeline.py
    ├── sql_source_test_pipeline.py
    ├── http_dest_test_pipeline.py
    └── kafka_dest_test_pipeline.py
```

## A stack that stays up

To debug, or to run the same tests again and again:

```bash
./scripts/e2e_dev.sh up                    # start the stack, or bring it up to date
./scripts/e2e_dev.sh test sources          # reset the state, then run a suite or pytest arguments
./scripts/e2e_dev.sh down                  # remove the containers and volumes
```

`up` prepares `e2e_workspace` and starts `docker-compose.e2e-infra.yml` (Elasticsearch, Kafka, the
mock servers) beside the project's own services. The top of the script lists its other commands.

## Service Ports

| Service             | Port | Description                |
| ------------------- | ---- | -------------------------- |
| PostgreSQL (E2E)    | 5433 | Test database              |
| Elasticsearch (E2E) | 9201 | Elasticsearch cluster      |
| Kafka (E2E)         | 9095 | Kafka broker (SASL)        |
| ReflowManager (E2E) | 8002 | Pipeline manager           |
| API (E2E)           | 8003 | Pipeline API               |
| Mock API Server     | 8092 | For API source tests       |
| Mock HTTP Server    | 8091 | For HTTP destination tests |

## Running Individual Tests

With a stack up. The script resets the state, seeds the test data and points the tests at the stack:

```bash
./scripts/e2e_dev.sh test tests/e2e/sources/test_elastic_source.py -v              # Elasticsearch source
./scripts/e2e_dev.sh test tests/e2e/sources/test_sql_source.py -v                  # SQL source
./scripts/e2e_dev.sh test tests/e2e/sources/test_api_source.py -v                  # API source
./scripts/e2e_dev.sh test tests/e2e/destinations/test_api_destination.py -v        # HTTP destination
./scripts/e2e_dev.sh test tests/e2e/destinations/test_kafka_destination.py -v      # Kafka destination
```

## Troubleshooting

### Services not starting

Services run in `e2e_workspace`. Only use `docker-compose` inside that directory.

```bash
cd e2e_workspace
docker-compose logs -f
```

### Clean State

Run the runner script again, as it cleans the workspace automatically.
