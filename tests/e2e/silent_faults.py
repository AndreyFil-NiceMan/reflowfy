"""What both suites share to check ``test_pipelines/silent_faults_pipelines.py``: starting a
run, waiting for it and reading what the mock received."""

import time
from typing import Any, Dict, List, Optional

import httpx

from tests.e2e.polling import POLL_INTERVAL

TERMINAL = ("completed", "failed", "cancelled")


class Runs:
    """The runs of one test, whose records arrive under ``self.run`` in the mock."""

    def __init__(self, manager_url: str, mock_url: str, run: str) -> None:
        self.manager = httpx.Client(base_url=manager_url, timeout=60)
        self.mock_url = mock_url
        self.run = run

    def start(self, pipeline: str, rate: Optional[float] = None, **params: Any) -> str:
        sent: Dict[str, Any] = {
            "pipeline_name": pipeline,
            "runtime_params": {"run": self.run, **params},
        }
        if rate is not None:
            sent["record_rate_limit"] = rate
        response = self.manager.post("/run", json=sent)
        assert response.status_code == 202, response.text
        return str(response.json()["execution_id"])

    def retry_while_running(self) -> Dict[str, Any]:
        """A run of four jobs that fail, 10 s apart, whose first is retried before the second
        is sent: the manager has not marked the first as sent yet (it does with the next
        send). Taken for one already sent, the retried job waited an hour."""
        sent = {
            "pipeline_name": "e2e_fault_retried",
            "runtime_params": {"run": self.run, "records": [{"id": i} for i in range(4)]},
            "rate_limit": 6,
        }
        response = self.manager.post("/run", json=sent)
        assert response.status_code == 202, response.text
        execution_id = str(response.json()["execution_id"])
        deadline = time.time() + 30
        states: List[str] = []
        while "failed" not in states:
            assert time.time() < deadline, states
            time.sleep(0.1)
            states = sorted(job["state"] for job in self.jobs(execution_id))
        assert states == ["failed", "pending", "pending", "pending"], "too late to test this"
        answer = self.manager.post(
            f"/executions/{execution_id}/retry-failed", params={"force": "true"}
        )
        assert answer.status_code == 200 and answer.json()["requeued"] == 1, answer.text
        return self.wait(execution_id)

    def wait(self, execution_id: str, timeout: float = 90) -> Dict[str, Any]:
        deadline = time.time() + timeout
        while time.time() < deadline:
            stats = self.manager.get(f"/executions/{execution_id}/stats").json()
            if stats.get("state") in TERMINAL:
                return {"execution_id": execution_id, **stats}
            time.sleep(POLL_INTERVAL)
        raise TimeoutError(f"{execution_id} did not finish: {self.jobs(execution_id)}")

    def finish(self, pipeline: str, rate: Optional[float] = None, **params: Any) -> Dict[str, Any]:
        return self.wait(self.start(pipeline, rate, **params))

    def jobs(self, execution_id: str) -> List[Dict[str, Any]]:
        return list(self.manager.get(f"/executions/{execution_id}/jobs").json())

    def received(self, name: str) -> List[Dict[str, Any]]:
        """The requests to ``/gaps/{run}/{name}``: body, query, tenant."""
        answer = httpx.get(f"{self.mock_url}/gaps/{self.run}/{name}", timeout=10)
        return list(answer.json()["requests"])

    def rows(self, name: str = "dest") -> List[Any]:
        return [row for request in self.received(name) for row in request["body"]]

    def child_rows(self, execution_id: str) -> List[Any]:
        """What the child runs of an execution delivered, once they are done."""
        deadline = time.time() + 60
        while time.time() < deadline:
            stats = self.manager.get(f"/executions/{execution_id}/stats").json()
            runs = stats["child_pipelines"]["runs"]
            if runs and all(r["state"] in TERMINAL for r in runs):
                return self.rows("child")
            time.sleep(POLL_INTERVAL)
        raise TimeoutError(f"the children of {execution_id} did not finish")
