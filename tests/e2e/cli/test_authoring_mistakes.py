"""The `reflowfy` executable on a pipeline with a mistake, with the services up.

Every case of tests/cli/test_authoring_mistakes.py runs here too (the gate measures the CLI
in this suite), plus the one that needs a service: a misspelled limit is refused before
anything is sent.
"""

import uuid

import httpx

from tests.cli.authoring_mistakes import pipeline
from tests.cli.test_authoring_mistakes import *  # noqa: F401,F403
from tests.cli.test_authoring_mistakes import flat
from tests.e2e.cli.conftest import WEBHOOK, live_env


def test_a_misspelled_limit_sends_nothing(project):
    run = f"typo-{uuid.uuid4().hex[:8]}"
    url = f"{WEBHOOK}/gaps/{run}/sent"
    send = f"from reflowfy import api_destination; return api_destination(url='{url}', body={{}})"

    def sent() -> int:
        return len(httpx.get(url, timeout=10).json()["requests"])

    text = pipeline("orders", settings="record_ratelimit = 5", define_destination=send)
    project.write_pipeline("orders", text)
    refused = project.cli("test", "orders", "--no-input", env=live_env())
    assert refused.code == 1, str(refused)
    assert "did you mean record_rate_limit?" in flat(refused)
    assert sent() == 0

    project.write_pipeline("orders", text.replace("record_ratelimit = 5", "rate_limit = 600"))
    fixed = project.cli("test", "orders", "--no-input", env=live_env())
    assert fixed.code == 0, str(fixed)
    assert sent() == 1


def test_new_projects_have_type_checking_on(project):
    settings = (project.path / "pyproject.toml").read_text()
    assert "[tool.pyright]" in settings and 'typeCheckingMode = "standard"' in settings
    made = project.cli("new", "pipeline", "typed_orders")
    assert made.code == 0, str(made)
    assert "@override" in (project.path / "src/pipelines/typed_orders.py").read_text()
