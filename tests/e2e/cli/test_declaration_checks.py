"""The `reflowfy` executable on a pipeline declared in a way the framework cannot use.

`validate` names every such pipeline in one run, and `test` refuses one before anything is
read or sent. The checks one by one: tests/unit/test_declaration_checks.py.
"""

import uuid

import httpx
import pytest

from tests.cli.authoring_mistakes import pipeline
from tests.cli.conftest import Project
from tests.cli.test_authoring_mistakes import flat
from tests.e2e.cli.conftest import WEBHOOK, live_env

RESERVED = (
    "Parameter 'batch_id' is a key reflowfy sets on every job, over the value a caller "
    "passes; give it another name"
)
HAND_WRITTEN = (
    "def define_parameters(self): "
    "from reflowfy import PipelineParameter; return [PipelineParameter(name='batch_id')]"
)
TYPED = """class OrderParams(RuntimeParams, total=False):
    created_at: int


class Orders(AbstractPipeline[OrderParams])"""

OWN_TEST = """
from reflowfy.testing import run_pipeline


def test_orders():
    result = run_pipeline("orders")
    assert result.error is None, str(result.error)
"""

#: Pipelines that cannot be built: name -> (its file, what `validate` says of it).
UNBUILDABLE = {
    "rate_text": (
        pipeline("rate_text", settings='rate_limit = "100"'),
        "Orders.rate_limit must be a number of jobs per minute or None, got '100'",
    ),
    "rate_negative": (
        pipeline("rate_negative", settings="rate_limit = -1"),
        "Orders.rate_limit must be positive or 0 (jobs per minute), got -1",
    ),
    "retyped_key": (
        pipeline("retyped_key").replace("class Orders(AbstractPipeline[RuntimeParams])", TYPED),
        "OrderParams.created_at: 'created_at' is a key reflowfy sets on every job",
    ),
    "bare_dedup": (
        pipeline(
            "bare_dedup",
            settings="enable_duplicate_records = False\n"
            "    def dedup_key(record, params): return record['id']",
        ),
        "Orders.dedup_key must take (record, runtime_params); a function set in the class "
        "body must be wrapped: dedup_key = staticmethod(...)",
    ),
    "short_hook": (
        pipeline("short_hook").replace(
            "define_destination(self, records: Any, runtime_params: Any)",
            "define_destination(self, records: Any)",
        ),
        "Orders.define_destination cannot be called with 2 argument(s): it must be "
        "def define_destination(self, records, runtime_params)",
    ),
}


def test_validate_names_every_declaration_the_framework_cannot_use(project: Project) -> None:
    for name, (text, _) in UNBUILDABLE.items():
        project.write_pipeline(name, text)
    project.write_pipeline("reserved_key", pipeline("reserved_key", settings=HAND_WRITTEN))
    # A builtin whose parameters Python cannot read gets the benefit of the doubt.
    builtin = "enable_duplicate_records = False\n    dedup_key = max"
    project.write_pipeline("builtin_dedup", pipeline("builtin_dedup", settings=builtin))

    listed = project.cli("validate", env=live_env())
    assert listed.code == 1, str(listed)
    out = flat(listed)
    for name, (_, says) in UNBUILDABLE.items():
        assert f"'{name}'" in out and says in out, str(listed)
    assert f"pipeline 'reserved_key': {RESERVED}" in out, str(listed)
    assert "✓ builtin_dedup" in out and "'builtin_dedup'" not in out, str(listed)
    assert f"{len(UNBUILDABLE) + 1} problem(s) found" in out, str(listed)
    assert "Traceback" not in listed.text, str(listed)

    # The same problems, now with the log that says where each was raised.
    debug = project.cli("validate", env={**live_env(), "LOG_LEVEL": "DEBUG"})
    assert debug.code == 1, str(debug)
    assert debug.text.count("Traceback (most recent call last)") == len(UNBUILDABLE), str(debug)
    assert "Pipeline 'rate_text' failed to register" in debug.text, str(debug)
    assert f"{len(UNBUILDABLE) + 1} problem(s) found" in flat(debug), str(debug)


def test_a_reserved_parameter_is_refused_before_a_run(project: Project) -> None:
    project.write_pipeline("reserved_key", pipeline("reserved_key", settings=HAND_WRITTEN))
    saving = ("--save-fixture", "tests/fixtures/reserved.json")
    refused = project.cli("test", "reserved_key", "--no-input", *saving, env=live_env())
    assert refused.code != 0, str(refused)
    assert RESERVED in flat(refused), str(refused)
    assert not (project.path / saving[1]).exists()

    ran = project.cli("test", "reserved_key", "--no-input", env=live_env())
    assert ran.code == 1 and RESERVED in flat(ran), str(ran)
    assert "Successfully sent" not in ran.text, str(ran)

    # A job that asks for a run of it is told at the call.
    start = "from reflowfy import start_pipeline; start_pipeline('reserved_key')"
    asking = pipeline("parent", define_destination=f"{start}; return console_destination()")
    project.write_pipeline("parent", asking)
    asked = project.cli("test", "parent", "--no-input", env=live_env())
    assert asked.code == 1, str(asked)
    assert RESERVED in flat(asked), str(asked)
    assert "Successfully sent" not in asked.text, str(asked)


@pytest.mark.parametrize(
    ("hook", "body", "says"),
    [
        (
            "define_jobs",
            "return {'id': 1}",
            "Orders.define_jobs returned dict; it returns a source, or (define_jobs) an iterable of jobs",
        ),
        (
            "define_jobs",
            "from reflowfy import job; return [job('kafka')]",
            "define_jobs returned str; it returns a source, or (define_jobs) an iterable of jobs",
        ),
        (
            "define_destination",
            "return 'kafka'",
            "Orders.define_destination returned str; it returns a destination such as "
            "kafka_destination(...), or a list of them",
        ),
    ],
)
def test_a_hook_that_returned_something_unusable_is_named(
    project: Project, hook: str, body: str, says: str
) -> None:
    text = pipeline("orders", **{hook: body})
    if hook == "define_jobs":
        text = text.replace("define_jobs(self, records: Any, ", "define_jobs(self, ")
    project.write_pipeline("orders", text)
    failed = project.cli("test", "orders", "--no-input", env=live_env())
    assert failed.code == 1, str(failed)
    assert says in flat(failed), str(failed)
    if hook == "define_jobs":  # and in the project's own tests, which plan it too
        project.write("tests/test_orders.py", OWN_TEST)
        own = project.pytest("tests/test_orders.py")
        assert own.code == 1, str(own)
        assert says in flat(own), str(own)


def test_a_log_level_that_does_not_exist_is_said(project: Project) -> None:
    project.write_pipeline("orders", pipeline("orders"))
    ran = project.cli("test", "orders", "--no-input", env={**live_env(), "LOG_LEVEL": "chatty"})
    assert ran.code == 0, str(ran)
    says = "Unrecognized LOG_LEVEL='chatty' (expected DEBUG|INFO|WARNING|ERROR)"
    assert says in flat(ran), str(ran)


def test_a_placeholder_nothing_fills_is_refused_and_sends_nothing(project: Project) -> None:
    run = f"decl-{uuid.uuid4().hex[:8]}"
    url = f"{WEBHOOK}/gaps/{run}/sent"

    def sent() -> int:
        return len(httpx.get(url, timeout=10).json()["requests"])

    def send(arguments: str) -> str:
        return pipeline(
            "orders",
            define_destination="from reflowfy import api_destination; "
            f"return api_destination({arguments}, body={{'ok': 1}})",
        )

    for where, arguments in (
        ("url", f"url='{url}?id={{id}}'"),
        ("params['id']", f"url='{url}', params={{'id': '{{id}}'}}"),
        ("headers['X-Id']", f"url='{url}', headers={{'X-Id': '{{id}}'}}"),
    ):
        project.write_pipeline("orders", send(arguments))
        refused = project.cli("test", "orders", "--no-input", env=live_env())
        assert refused.code == 1, str(refused)
        says = f"api_destination: {where} has the placeholder {{id}}, which is filled from each"
        assert says in flat(refused), str(refused)
        assert "return it from a @destination(per_record=True) function" in flat(refused), str(
            refused
        )
    assert sent() == 0

    # What the message asks for: one request for each of the two records.
    fixed = f"api_destination(url='{url}', params={{'id': '{{data.id}}'}})"
    project.write_pipeline(
        "orders",
        pipeline(
            "orders",
            define_destination="from reflowfy import api_destination, destination; "
            f"return destination('each', per_record=True)(lambda record, params: {fixed})",
        ),
    )
    ran = project.cli("test", "orders", "--no-input", env=live_env())
    assert ran.code == 0, str(ran)
    assert sent() == 2
