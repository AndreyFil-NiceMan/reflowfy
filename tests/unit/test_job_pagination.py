"""Cursor pagination and legacy job/error responses."""

from datetime import datetime, timedelta

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, event
from sqlalchemy.orm import sessionmaker

from reflowfy.reflow_manager.app import app
from reflowfy.reflow_manager.database import get_db
from reflowfy.store.models import Base, Execution, Job

T0 = datetime(2026, 1, 1)


@pytest.fixture
def surface(tmp_path):
    engine = create_engine(
        f"sqlite:///{tmp_path}/pages.db", connect_args={"check_same_thread": False}
    )
    Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine)
    with factory() as db:
        db.add(Execution(execution_id="e", pipeline_name="p", state="running"))
        db.flush()
        for number in range(6):
            db.add(
                Job(
                    job_id=f"j{number}",
                    execution_id="e",
                    job_payload={"password": "secret"},
                    batch_number=number,
                    state="failed" if number % 2 == 0 else "completed",
                    created_at=T0 + timedelta(seconds=number // 3),
                    completed_at=T0,
                    error_message="postgresql://user:secret@host/db",
                    error_traceback="failure",
                )
            )
        db.commit()

    def override():
        with factory() as db:
            yield db

    app.dependency_overrides[get_db] = override
    statements = []
    event.listen(
        engine, "before_cursor_execute", lambda c, cur, sql, p, ctx, many: statements.append(sql)
    )
    try:
        yield TestClient(app), statements
    finally:
        app.dependency_overrides.pop(get_db, None)
        engine.dispose()


def _pages(client, path, **params):
    items = []
    cursor = None
    while True:
        response = client.get(path, params={**params, **({"cursor": cursor} if cursor else {})})
        assert response.status_code == 200, response.text
        body = response.json()
        items.extend(body["items"])
        cursor = body["next_cursor"]
        if cursor is None:
            return items


def test_jobs_keyset_matches_legacy_with_ties_and_filters(surface):
    client, _ = surface
    legacy = client.get("/executions/e/jobs").json()
    assert [row["job_id"] for row in legacy] == [f"j{i}" for i in range(6)]
    assert _pages(client, "/executions/e/jobs/page", limit=2) == legacy
    failed = client.get("/executions/e/jobs", params={"state": "failed", "limit": 2, "offset": 1})
    assert [row["job_id"] for row in failed.json()] == ["j2", "j4"]
    assert [
        row["job_id"] for row in _pages(client, "/executions/e/jobs/page", state="failed", limit=1)
    ] == ["j0", "j2", "j4"]
    assert "secret" not in str(legacy)


def test_errors_are_projected_and_redacted_for_both_routes(surface):
    client, statements = surface
    legacy = client.get("/executions/e/errors").json()
    assert [row["job_id"] for row in legacy] == ["j0", "j2", "j4"]
    assert "secret" not in str(legacy)
    assert _pages(client, "/executions/e/errors/page", limit=1) == legacy
    job_selects = [sql for sql in statements if "FROM jobs" in sql]
    assert job_selects
    assert all("job_payload" not in sql and "parked_records" not in sql for sql in job_selects)


@pytest.mark.parametrize("route", ["jobs/page", "errors/page"])
def test_page_validation_and_missing_execution(surface, route):
    client, _ = surface
    path = f"/executions/e/{route}"
    for params in ({"limit": 0}, {"limit": 1001}, {"cursor": "garbage"}):
        assert client.get(path, params=params).status_code == 422
    assert client.get(f"/executions/missing/{route}").status_code == 404
    assert client.get("/executions/e/jobs/page", params={"state": "typo"}).status_code == 422
    assert len(client.get(path).json()["items"]) in (3, 6)
