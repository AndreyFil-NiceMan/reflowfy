"""The answer models (``reflowfy.contracts``): what a route declares is what it answers."""

from typing import Any, Dict

import pytest
from fastapi import FastAPI
from fastapi.exceptions import ResponseValidationError
from fastapi.testclient import TestClient
from pydantic import ValidationError

from reflowfy.contracts import ExecutionAction, ExecutionSummary
from reflowfy.contracts.executions import Checkpoint
from reflowfy.store.states import ExecutionState


def _summary(**over: Any) -> Dict[str, Any]:
    row: Dict[str, Any] = {
        "execution_id": "e1",
        "pipeline_name": "p",
        "state": ExecutionState.RUNNING,
        "total_jobs": 1,
        "jobs_dispatched": 0,
        "jobs_completed": 0,
        "jobs_failed": 0,
        "deduplicated_jobs": 0,
        "created_at": "2026-12-01T10:00:00",
        "updated_at": "2026-12-01T10:00:00",
        "completed_at": None,
    }
    row.update(over)
    return row


def test_a_documented_value_outside_its_values_is_refused() -> None:
    """The console's types are the union of a field's values: a state the code does not write
    from store.states is a bug, refused where the answer is made, not handed to the console."""
    with pytest.raises(ValidationError, match="state is 'exploded', not one of"):
        ExecutionSummary.model_validate(_summary(state="exploded"))
    with pytest.raises(ValidationError, match="triggered_by is 'cron'"):
        ExecutionSummary.model_validate(_summary(triggered_by="cron"))
    with pytest.raises(ValidationError, match="state is 'done'"):
        Checkpoint.model_validate(
            {
                "batch_number": 0,
                "total_jobs": 1,
                "pending": 0,
                "completed": 1,
                "failed": 0,
                "state": "done",
            }
        )


def test_an_optional_documented_field_may_be_left_out_or_none() -> None:
    """Rows from before a column carry None there."""
    assert ExecutionSummary.model_validate(_summary()).triggered_by is None
    assert ExecutionSummary.model_validate(_summary(triggered_by=None)).triggered_by is None
    assert ExecutionSummary.model_validate(_summary(triggered_by="api")).triggered_by == "api"


def _app(answer: Dict[str, Any]) -> TestClient:
    app = FastAPI()

    @app.post(
        "/executions/{execution_id}/pause",
        response_model=ExecutionAction,
        response_model_exclude_unset=True,
    )
    def pause(execution_id: str) -> Dict[str, Any]:
        return answer

    return TestClient(app)


def test_a_route_answers_exactly_the_keys_it_wrote_and_keeps_the_ones_the_model_does_not_name() -> (
    None
):
    """exclude_unset: no key the route did not write appears as null; extra="allow": a field
    added to a row reaches the client before the model names it."""
    row = _summary(new_column=3)
    answer = _app({"message": "paused", "execution": row}).post("/executions/e1/pause").json()

    assert answer == {"message": "paused", "execution": row}


def test_a_route_whose_answer_breaks_its_contract_fails_instead_of_answering() -> None:
    client = _app({"message": "paused", "execution": _summary(state="exploded")})

    with pytest.raises(ResponseValidationError):
        client.post("/executions/e1/pause")
    missing = _app({"message": "paused"})
    with pytest.raises(ResponseValidationError):
        missing.post("/executions/e1/pause")
