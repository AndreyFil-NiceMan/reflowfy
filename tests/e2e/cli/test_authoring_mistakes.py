"""The `reflowfy` executable on a pipeline with a mistake, with the services up.

The cases of tests/cli/test_authoring_mistakes.py run here too (the gate measures the CLI in
this suite), plus the one that needs a service: a misspelled limit is refused before anything
is sent.
"""

import uuid

import httpx

from tests.cli import test_authoring_mistakes as cases
from tests.cli.authoring_mistakes import pipeline
from tests.e2e.cli.conftest import WEBHOOK, live_env


def test_a_hook_that_returned_nothing_usable_is_shown_at_its_line(project):
    for hook, body, says in cases.FORGOTTEN:
        cases.test_a_forgotten_return_names_the_hook_and_its_line(project, hook, body, says)
    cases.test_a_push_pipeline_and_a_decorated_hook_point_at_the_def(project)
    cases.test_a_plain_function_as_a_step_says_to_decorate_it(project)
    cases.test_an_ordinary_error_in_a_step_still_points_at_its_line(project)
    cases.test_the_projects_own_tests_say_a_forgotten_return_too(project)


def test_a_misspelled_name_is_refused_and_the_authors_own_is_not(project):
    cases.test_a_misspelled_setting_stops_test_and_validate(project)
    cases.test_a_setting_cut_short_stops_test_and_validate(project)
    cases.test_a_name_of_the_authors_own_is_left_alone(project)
    cases.test_a_setting_the_author_reads_is_not_a_misspelling(project)


def test_a_pipeline_that_did_not_register_says_why(project):
    cases.test_a_pipeline_without_a_name_is_reported(project)
    cases.test_a_misspelled_hook_is_one_short_error(project)
    cases.test_a_failed_import_is_one_line_with_the_authors_line(project)


def test_a_file_outside_the_project_says_why_its_pipeline_is_missing(project):
    cases.test_a_file_outside_the_project_says_why_its_pipeline_is_missing(project)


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
    assert "did you mean record_rate_limit?" in cases.flat(refused)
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
