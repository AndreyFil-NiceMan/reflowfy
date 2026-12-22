"""A mistake in a pipeline's code is said in the author's terms, with the author's line."""

import pytest

from tests.cli.authoring_mistakes import pipeline

FORGOTTEN = [
    ("define_source", "mock_source(data=[{'id': 1}])", "did it forget `return`?"),
    ("define_destination", "console_destination()", "did it forget `return`?"),
    ("define_transformations", "pass", "return [] for no steps"),
]


def flat(result) -> str:
    return " ".join(result.text.split())


@pytest.mark.parametrize(("hook", "body", "says"), FORGOTTEN)
def test_a_forgotten_return_names_the_hook_and_its_line(project, hook, body, says):
    path = project.write_pipeline("orders", pipeline("orders", **{hook: body}))
    line = next(n for n, text in enumerate(path.read_text().splitlines(), 1) if hook in text)

    result = project.cli("test", "orders", "--no-input", "--dry-run")

    assert result.code == 1, str(result)
    assert f"HookResultError: Orders.{hook} returned None" in flat(result), str(result)
    assert says in flat(result)
    assert f"orders.py:{line} in {hook}" in flat(result), str(result)
    assert "job_runner.py" not in result.text and "abstract_pipeline.py" not in result.text


def test_a_plain_function_as_a_step_says_to_decorate_it(project):
    body = "return [lambda records, params: records]"
    project.write_pipeline("orders", pipeline("orders", define_transformations=body))

    result = project.cli("test", "orders", "--no-input", "--dry-run")

    assert result.code == 1, str(result)
    assert "returned the plain function <lambda>" in flat(result)
    assert "decorated with @transformation" in flat(result)
    assert "orders.py:" in result.text


def test_a_misspelled_setting_stops_test_and_validate(project):
    project.write_pipeline("orders", pipeline("orders", settings="ratelimit = 5"))

    tested = project.cli("test", "orders", "--no-input", "--dry-run")
    assert tested.code == 1, str(tested)
    assert "Orders.ratelimit has no effect; did you mean rate_limit?" in flat(tested)
    assert "Fetched" not in tested.text

    validated = project.cli("validate")
    assert validated.code == 1, str(validated)
    assert "pipeline 'orders': Orders.ratelimit has no effect" in flat(validated)


def test_a_name_of_the_authors_own_is_left_alone(project):
    settings = "_ratelimit = 5; batch_url = 'x'; max_rate_limit = 9"
    project.write_pipeline("orders", pipeline("orders", settings=settings))

    assert project.cli("test", "orders", "--no-input", "--dry-run").code == 0
    assert project.cli("validate").code == 0


def test_a_pipeline_without_a_name_is_reported(project):
    project.write_pipeline("orders", pipeline("orders", named=False))

    tested = project.cli("test", "orders", "--no-input")
    assert tested.code == 1, str(tested)
    assert "pipeline class Orders has no name of its own" in flat(tested)
    assert "No pipeline named 'orders'" in flat(tested)

    validated = project.cli("validate")
    assert validated.code == 1, str(validated)
    assert "src/pipelines/orders.py: pipeline class Orders has no name" in flat(validated)


def test_a_misspelled_hook_is_one_short_error(project):
    text = pipeline("orders", define_transformations="", define_transformation="return []")
    project.write_pipeline("orders", text)

    by_path = ("test", "src/pipelines/orders.py", "--no-input")
    for command in (("test", "orders", "--no-input"), by_path, ("validate",)):
        result = project.cli(*command)
        assert result.code == 1, str(result)
        assert "does not implement define_transformations" in flat(result)
        assert "define_transformation looks like a misspelling" in flat(result)
        assert flat(result).count("does not implement") == 1, str(result)
        assert "Traceback" not in result.text


def test_a_failed_import_is_one_line_with_the_authors_line(project):
    project.write_pipeline("orders", "import json\n\nimport pandaz\n")

    for command in (("test", "my_pipeline", "--no-input"), ("validate",)):
        result = project.cli(*command)
        assert result.code == 1, str(result)
        assert "No module named 'pandaz' (line 3)" in flat(result), str(result)
        assert "Traceback" not in result.text and "importlib" not in result.text

    loud = project.cli("test", "my_pipeline", "--no-input", "-v")
    assert "Traceback" in loud.text, str(loud)


def test_a_file_outside_the_project_says_why_its_pipeline_is_missing(project):
    raising = pipeline("orders", __init__="raise KeyError('ES_URL')").replace(
        "__init__(self, records: Any, runtime_params: Any) -> Any", "__init__(self) -> None"
    )
    path = project.write("scratch/orders.py", raising)

    result = project.cli("test", str(path), "--no-input", "--dry-run")

    assert result.code == 1, str(result)
    assert "Pipeline 'orders' failed to register: KeyError: 'ES_URL'" in flat(result), str(result)
    assert "scratch/orders.py, line" in flat(result), str(result)

    unnamed = project.write("scratch/unnamed.py", pipeline("unnamed", named=False))
    result = project.cli("test", str(unnamed), "--no-input", "--dry-run")
    assert "unnamed.py: pipeline class Orders has no name of its own" in flat(result), str(result)

    taken = project.write("scratch/taken.py", pipeline("my_pipeline"))
    result = project.cli("test", str(taken), "--no-input", "--dry-run")
    assert result.code == 1, str(result)
    assert "'my_pipeline' is used by 2 classes" in flat(result), str(result)


def test_a_setting_the_author_reads_is_not_a_misspelling(project):
    reads = "return self.rate_limits['eu']"
    text = pipeline("orders", settings="rate_limits = {'eu': 600}", define_rate_limit=reads)
    text = text.replace("define_rate_limit(self, records: Any, ", "define_rate_limit(self, ")
    project.write_pipeline("orders", text)

    assert project.cli("test", "orders", "--no-input", "--dry-run").code == 0
    assert project.cli("validate").code == 0
