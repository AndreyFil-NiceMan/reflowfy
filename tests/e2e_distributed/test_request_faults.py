"""Distributed E2E: the faults of the 2026-12-23 bug hunt in what a request asks of the
services, with the runs going over Kafka to real workers. The checks are those of
``tests/e2e/test_request_faults.py``."""

import os
from pathlib import Path
from typing import Iterator

import httpx
import pytest

from tests.cli import conftest as cli_harness
from tests.e2e.cli.request_faults import (
    check_a_step_frozen_twice,
    check_the_options_of_a_database_url,
)
from tests.e2e.request_faults import (
    check_a_dispatch_that_cannot_start,
    check_a_number_names_its_choice,
    check_jobs_waiting_for_a_retry_hold_nobody,
    check_refusals,
    check_the_database_options,
    check_the_newest_of_each_pipeline,
)

from .helpers import Manager

API_URL = os.getenv("E2E_DIST_API_URL", "http://localhost:8003")

# The CLI harness's fixtures, shared rather than copied.
_scaffold = cli_harness._scaffold
base_env = cli_harness.base_env
cli_command = cli_harness.cli_command
import_root = cli_harness.import_root
project = cli_harness.project

DATABASE_URL = os.getenv("E2E_DIST_DATABASE_URL", "")


@pytest.fixture
def api() -> Iterator[httpx.Client]:
    with httpx.Client(base_url=API_URL, timeout=60) as client:
        yield client


def test_values_no_store_can_hold_are_refused(manager: Manager, api: httpx.Client) -> None:
    check_refusals(manager.http)
    check_refusals(api)


def test_a_dispatch_that_cannot_start_says_why(manager: Manager, api: httpx.Client) -> None:
    assert DATABASE_URL, "set E2E_DIST_DATABASE_URL (the deployment's Postgres)"
    check_a_dispatch_that_cannot_start(api, manager.http, DATABASE_URL)


def test_a_number_names_its_choice_and_its_run_is_the_newest(
    manager: Manager, api: httpx.Client
) -> None:
    check_a_number_names_its_choice(api, manager.wait)
    check_the_newest_of_each_pipeline(api)


def test_jobs_waiting_for_a_retry_hold_nobody(manager: Manager) -> None:
    check_jobs_waiting_for_a_retry_hold_nobody(manager.http)


def test_a_step_frozen_twice_in_a_chain(project: cli_harness.Project, manager: Manager) -> None:
    check_a_step_frozen_twice(project)


def test_a_deploy_of_the_running_version_keeps_the_databases_options(
    project: cli_harness.Project, manager: Manager, tmp_path: Path
) -> None:
    ran = check_the_options_of_a_database_url(project, tmp_path)
    assert f"worker.image.tag={manager.http.get('/health').json()['version']}" in ran, ran


def test_a_job_runs_with_the_options_of_the_database_address(manager: Manager) -> None:
    assert DATABASE_URL, "set E2E_DIST_DATABASE_URL (the deployment's Postgres)"
    check_the_database_options(manager.http, DATABASE_URL, "e2e-worker")
