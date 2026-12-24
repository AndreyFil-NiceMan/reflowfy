"""E2E: the faults of the 2026-12-23 bug hunt in what a request asks of the services, and in
the live feed. Pipelines: ``test_pipelines/request_faults_pipelines.py``."""

import os
import re
import uuid
from typing import Any, Iterator

import httpx
import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session

from reflowfy.store.models import Execution, PipelineStart
from tests.e2e.conftest import API_URL, REFLOW_MANAGER_URL
from tests.e2e.live_events import events, follow
from tests.e2e.request_faults import (
    RATIO,
    check_a_dispatch_that_cannot_start,
    check_a_number_names_its_choice,
    check_jobs_waiting_for_a_retry_hold_nobody,
    check_refusals,
    check_the_database_options,
    check_the_newest_of_each_pipeline,
)

DATABASE_URL = os.getenv(
    "E2E_DATABASE_URL", "postgresql://reflowfy:reflowfy@localhost:5433/reflowfy"
)


@pytest.fixture
def manager() -> Iterator[httpx.Client]:
    with httpx.Client(base_url=REFLOW_MANAGER_URL, timeout=60) as client:
        yield client


@pytest.fixture
def api() -> Iterator[httpx.Client]:
    with httpx.Client(base_url=API_URL, timeout=60) as client:
        yield client


def test_values_no_store_can_hold_are_refused(manager: httpx.Client, api: httpx.Client) -> None:
    check_refusals(manager)
    check_refusals(api)


def test_a_dispatch_that_cannot_start_says_why(manager: httpx.Client, api: httpx.Client) -> None:
    check_a_dispatch_that_cannot_start(manager, manager, DATABASE_URL)
    check_a_dispatch_that_cannot_start(api, manager, DATABASE_URL)


def test_a_number_names_its_choice_and_its_run_is_the_newest(
    manager: httpx.Client, api: httpx.Client, wait_for_pipeline_completion: Any
) -> None:
    check_a_number_names_its_choice(api, wait_for_pipeline_completion)
    for client in (manager, api):
        check_the_newest_of_each_pipeline(client)


def test_jobs_waiting_for_a_retry_hold_nobody(manager: httpx.Client) -> None:
    check_jobs_waiting_for_a_retry_hold_nobody(manager)


def test_a_job_runs_with_the_options_of_the_database_address(manager: httpx.Client) -> None:
    check_the_database_options(manager, DATABASE_URL, "e2e")


def test_the_console_is_asked_for_each_time_and_its_files_once(api: httpx.Client) -> None:
    page = api.get("/ui/")
    assert (page.status_code, page.headers["cache-control"]) == (200, "no-cache")
    scripts = re.findall(r'src="([^"]+)"', page.text)
    built = [script for script in scripts if "assets/" in script]
    assert built, scripts
    for script in scripts:
        file = api.get(httpx.URL(f"{API_URL}/ui/").join(script))
        # Only a name that holds the hash of its content may be kept for good.
        kept = "immutable" in file.headers["cache-control"]
        assert (file.status_code, kept) == (200, script in built), script


def test_a_run_that_cannot_be_read_ends_only_its_own_stream() -> None:
    """One console open on it ended the stream of every other console, again and again."""
    key = f"request-fault-{uuid.uuid4().hex[:10]}"
    engine = create_engine(DATABASE_URL)
    with Session(engine) as db:
        db.add(Execution(execution_id=key, pipeline_name=RATIO, state="paused"))
        db.add(
            PipelineStart(
                execution_id=f"{key}-child",
                parent_execution_id=key,
                parent_job_id="none",
                pipeline_name=RATIO,
                status="unheard-of",
            )
        )
        db.commit()
    try:
        with httpx.stream("GET", f"{API_URL}/events", timeout=30) as healthy:
            told = events(healthy)
            follow(told, lambda event: event[0] == "executions")
            with httpx.stream(
                "GET", f"{API_URL}/events", params={"execution": key}, timeout=30
            ) as broken:
                assert not [e for e in events(broken) if e[0] == "execution"]  # and it ends
            with Session(engine) as db:
                db.query(Execution).filter_by(execution_id=key).update({"state": "cancelled"})
                db.commit()
            follow(
                told,
                lambda event: event[0] == "executions"
                and any((r["execution_id"], r["state"]) == (key, "cancelled") for r in event[1]),
            )
    finally:
        with Session(engine) as db:
            db.query(PipelineStart).filter_by(parent_execution_id=key).delete()
            db.query(Execution).filter_by(execution_id=key).delete()
            db.commit()
        engine.dispose()
