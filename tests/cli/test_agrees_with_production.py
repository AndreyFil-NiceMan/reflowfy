"""`validate` and `test` refuse what production refuses, and say it once and in one line."""

from tests.cli.authoring_mistakes import pipeline
from tests.cli.test_authoring_mistakes import flat

#: A pipeline whose class body asks a database for its parameters.
ASKS = """
    def define_parameters(self) -> Any:
        raise ConnectionError("cannot reach postgresql://u:pa55word@db/shop")
"""

#: A pipeline that refuses a run of two days in the wrong order.
REFUSES = """
    def validate_parameters(self, runtime_params: Any) -> Any:
        if runtime_params.get("mode") == "down":
            raise ConnectionError("no answer from the calendar")
        return ["to_day is before from_day"]
"""


def test_validate_names_the_pipeline_whose_parameters_cannot_be_read(project):
    path = project.write_pipeline("asks", pipeline("asks") + ASKS)
    project.write_pipeline("later", pipeline("later") + ASKS)
    line = 1 + path.read_text().splitlines().index(ASKS.splitlines()[2])

    result = project.cli("validate")

    assert result.code == 1, str(result)
    said = "parameters cannot be read: ConnectionError: cannot reach postgresql://u:***@db/shop"
    for name in ("asks", "later"):  # the first one does not hide the rest
        assert f"pipeline '{name}': its {said}" in flat(result), str(result)
    assert f"line {line}" in flat(result), str(result)
    assert "Traceback" not in result.text and "pa55word" not in result.text
    assert "2 problem(s) found" in flat(result), str(result)


def test_a_run_the_pipeline_refuses_is_refused_here_too(project):
    project.write_pipeline("days", pipeline("days") + REFUSES)

    refused = project.cli("test", "days", "--no-input", "--dry-run")
    raised = project.cli("test", "days", "--no-input", "--dry-run", "-p", "mode=down")

    assert refused.code == 2, str(refused)
    assert "❌ to_day is before from_day" in refused.text
    assert raised.code == 1 and "no answer from the calendar" in raised.text, str(raised)
    assert "Test complete" not in refused.text + raised.text


def test_a_dry_run_refuses_a_record_rate_its_destination_cannot_follow(project):
    api = "api_destination(url='http://127.0.0.1:9/hook')"
    for name, sends_to in (("one", api), ("both", f"fan_out({api}, console_destination())")):
        text = pipeline(name, "record_rate_limit = 60", define_destination=f"return {sends_to}")
        project.write_pipeline(name, "from reflowfy import api_destination, fan_out\n" + text)

        result = project.cli("test", name, "--no-input", "--dry-run")

        assert result.code == 1, str(result)
        assert "cannot follow a record rate limit" in flat(result), str(result)
        assert "Where" not in result.text, str(result)  # no line of the author's raised it
        assert "-vv for the full traceback" in result.text
