"""Every setting of the scaffolded ``.env`` reaches the chart on every deploy, or is known
to be this machine's; what the user's pipelines read is passed on, or named as not sent."""

import importlib.util
import logging
import os
import re
from pathlib import Path
from typing import Any, Dict, List

import pytest
import typer
import typer.main
import yaml
from dotenv import dotenv_values

from reflowfy.analytics.settings import AnalyticsSettings
from reflowfy.cli.deploy_values import (
    CHART_VALUES,
    DEPLOY_ONLY,
    HISTORY_VALUES,
    LOCAL_ONLY,
    OPTIONS,
    VALUES_FILE_ONLY,
    chart_values,
    compose_env_note,
    load_pipelines_env,
    own_variables,
    pipelines_env_note,
)
from reflowfy.cli.main import app
from reflowfy.cli.utils import quiet_loading
from tests.unit.test_cli_deploy_unit import BASE, calls, deploy, runner, set_map

__all__ = ["calls"]  # the fixture, shared rather than copied

ROOT = Path(__file__).parents[2] / "reflowfy"
CHART = ROOT / "helm/reflowfy"
TEMPLATE = ROOT / "templates/.env.template"
KNOWN = {*OPTIONS, *DEPLOY_ONLY, *CHART_VALUES, *HISTORY_VALUES, *LOCAL_ONLY}
#: What the chart works out by itself, for the services and for their init container.
CHART_FIXED = {
    *("HOST", "PORT", "API_HOST", "API_PORT", "POD_NAME", "POD_NAMESPACE", "NODE_NAME"),
    *("REFLOW_MANAGER_URL", "REFLOW_MANAGER_HOST", "REFLOW_MANAGER_PORT"),
    *("DATABASE_PASSWORD", "DATABASE_HOST", "DATABASE_PORT", "REFLOWFY_RATE_SCHEDULER_URL"),
    *("FORWARDED_ALLOW_IPS", "OTEL_EXPORTER_OTLP_HEADERS"),
}

CHANGED = {
    "KAFKA_SECURITY_PROTOCOL": "SASL_SSL",
    "KAFKA_SASL_MECHANISM": "SCRAM-SHA-512",
    "ENVIRONMENT": "staging",
    "LOG_LEVEL": "WARNING",
    "LOG_JSON": "false",
    "ELASTIC_LOG_INDEX": "a,b",
    "ELASTIC_LOG_VERIFY_CERTS": "true",
    "ELASTIC_LOG_CA_CERTS": "/app/ca.pem",
    "ELASTIC_LOG_FLUSH_DOCS": "10",
    "ELASTIC_LOG_FLUSH_SECONDS": "5",
    "ELASTIC_LOG_QUEUE_MAX": "99",
    "OTEL_EXPORTER_OTLP_ENDPOINT": "http://apm:8200",
    "OTEL_TRACES_SAMPLER_ARG": "0",
    "REFLOWFY_TRACE_SAMPLE_RATIO": "0.5",
    "REFLOWFY_TRACE_KEEP_ERRORS": "false",
    "REFLOWFY_TRACE_SLOW_JOB_SECONDS": "7",
    "REFLOWFY_TRACE_STEPS": "false",
    "REFLOWFY_TRACE_MAX_BUFFERED_SPANS": "0",
    "JOB_TIMEOUT_SECONDS": "600",
    "REFLOWFY_PARK_CHUNKS": "true",
}


def _options() -> Dict[str, str]:
    """Variable -> option of `reflowfy deploy`."""
    command: Any = typer.main.get_command(app)
    return {str(p.envvar): p.name for p in command.commands["deploy"].params if p.envvar}


def test_every_name_in_the_env_template_reaches_the_chart_or_is_local() -> None:
    assert [n for n in dotenv_values(TEMPLATE) if n not in KNOWN] == []


def test_every_option_and_only_an_option_is_in_its_table() -> None:
    assert set(_options()) | {"DATABASE_URL"} == {*OPTIONS, *DEPLOY_ONLY}


def test_every_variable_the_chart_sets_has_a_place_it_comes_from() -> None:
    """JOB_TIMEOUT_SECONDS=600 in .env was neither sent nor told where to go: deploy's advice, a
    Secret, loses to the chart's own 0."""
    names = ("_helpers.tpl", "api.yaml", "reflow-manager.yaml", "worker.yaml")
    text = "".join((CHART / "templates" / name).read_text() for name in names)
    given = set(re.findall(r"- name: ([A-Z][A-Z0-9_]+)$", text, re.MULTILINE))
    assert given - KNOWN - set(VALUES_FILE_ONLY) == CHART_FIXED


def test_every_history_setting_has_a_chart_value() -> None:
    # A file of this machine: the cluster takes a Secret, and deploy says so.
    assert set(AnalyticsSettings().by_variable()) - set(HISTORY_VALUES) == {"CLICKHOUSE_CA_CERTS"}


def test_the_compose_file_passes_every_history_setting_to_the_manager() -> None:
    """Seven were read by the manager and passed by nobody: set in .env, they did nothing."""
    services = yaml.safe_load((ROOT / "templates/docker-compose.yml").read_text())["services"]
    environment = services["reflow-manager"]["environment"]
    for name in AnalyticsSettings().by_variable():
        assert str(environment.get(name)).startswith(f"${{{name}:-"), name


@pytest.mark.parametrize("value, sent", [("1", "true"), ("TRUE", "true"), ("no", "false")])
def test_a_switch_is_sent_as_the_worker_reads_it(
    monkeypatch: pytest.MonkeyPatch, value: str, sent: str
) -> None:
    monkeypatch.setenv("REFLOWFY_PARK_CHUNKS", value)
    assert chart_values(telemetry=False)["worker.parkChunks"] == sent


def test_every_setting_changed_in_env_is_sent(
    calls: List[Dict[str, Any]], monkeypatch: pytest.MonkeyPatch
) -> None:
    assert set(CHANGED) == set(CHART_VALUES)
    for name, value in CHANGED.items():
        monkeypatch.setenv(name, value)
    result = deploy(*BASE)
    assert result.exit_code == 0, result.output
    sent = set_map(calls[0]["cmd"])
    escaped = {**CHANGED, "ELASTIC_LOG_INDEX": r"a\,b"}  # not helm's next pair
    assert {name: sent[key] for name, key in CHART_VALUES.items()} == escaped


def test_every_chart_value_sent_exists_in_the_chart() -> None:
    """Helm ignores a key the chart does not know."""
    chart = yaml.safe_load((CHART / "values.yaml").read_text())
    keys = [*CHART_VALUES.values(), *OPTIONS.values(), *HISTORY_VALUES.values()]
    for key in [*keys, *(key for keys in VALUES_FILE_ONLY.values() for key in keys)]:
        node: Any = chart
        for part in key.partition("[")[0].split("."):
            assert part in node, key
            node = node[part]
    assert chart["extraEnv"] == chart["extraEnvFrom"] == []


def test_a_zero_or_false_is_not_replaced_by_the_charts_default() -> None:
    """helm's `default` takes 0 and false for unset: LOG_JSON=false logged JSON."""
    helpers = (CHART / "templates/_helpers.tpl").read_text()
    for value in (".logJson", ".tracesSamplerArg", ".maxBufferedSpans"):
        assert f"{value} | default" not in helpers


def test_the_log_level_and_the_users_variables_are_in_every_service() -> None:
    for service in ("api", "reflow-manager", "worker"):
        text = (CHART / f"templates/{service}.yaml").read_text()
        assert text.count("- name: LOG_LEVEL") == 1, service
        assert ".Values.observability.logLevel" in text, service
        assert 'include "reflowfy.env" (dict' in text, service
        assert 'include "reflowfy.envFrom" (dict' in text, service


def test_blank_and_this_machines_values_are_not_sent(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in CHART_VALUES:
        monkeypatch.setenv(name, " ")
    monkeypatch.setenv("ENVIRONMENT", "local")  # what init wrote before
    assert chart_values(telemetry=False) == {}
    monkeypatch.setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://otel-collector:4318")
    assert chart_values(telemetry=False) == {
        "observability.otel.endpoint": "http://otel-collector:4318"
    }
    # The chart's own collector: it refuses an endpoint beside it.
    assert chart_values(telemetry=True) == {}


def test_the_scaffold_does_not_send_this_machines_kafka_or_environment() -> None:
    values = dotenv_values(TEMPLATE)
    assert values["KAFKA_BOOTSTRAP_SERVERS"] == "" and values["ENVIRONMENT"] == ""


def test_a_scaffolded_env_deploys_only_with_a_kafka_given(
    calls: List[Dict[str, Any]], monkeypatch: pytest.MonkeyPatch
) -> None:
    for name, value in dotenv_values(TEMPLATE).items():
        monkeypatch.setenv(name, value or "")
    result = deploy("--registry", "reg.local")
    assert result.exit_code == 1 and "Kafka is required" in result.output
    assert calls == []


# ----- the user's own variables -------------------------------------------------------


@pytest.fixture
def project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    (tmp_path / "src/pipelines").mkdir(parents=True)
    monkeypatch.chdir(tmp_path)
    compose = (ROOT / "templates/docker-compose.yml").read_text()
    (tmp_path / "docker-compose.yml").write_text(compose)
    (tmp_path / ".env").write_text(
        TEMPLATE.read_text() + "\nORDERS_DB_URL=postgresql://u:hunter2@db/x\n"
        "TRANSFORM_CONCURRENCY=4\nREFLOWFY_API_TOKEN=t\nCLICKHOUSE_CLUSTER=c\n"
    )
    return tmp_path


def test_the_scaffolded_names_are_not_taken_for_the_users(project: Path) -> None:
    (project / ".env").write_text(TEMPLATE.read_text())
    assert own_variables(project) == ([], [])
    assert pipelines_env_note(project, None) is None
    assert compose_env_note(project) is None
    # An option of deploy that the template lacks is no variable of the user's either.
    (project / ".env").write_text("".join(f"{name}=x\n" for name in _options()))
    assert own_variables(project) == ([], [])


def test_deploy_names_what_it_does_not_send_never_its_value(
    calls: List[Dict[str, Any]], project: Path
) -> None:
    (project / ".env.pipelines").write_text("CRM_TOKEN=s3cret\nLOG_LEVEL=DEBUG\n")
    result = deploy(*BASE)
    assert result.exit_code == 0, result.output
    said = "Not sent to the cluster: CRM_TOKEN, LOG_LEVEL, ORDERS_DB_URL, TRANSFORM_CONCURRENCY."
    assert said in result.output
    assert "--from-env-file=.env.pipelines" in result.output
    seen = result.output + " ".join(calls[0]["cmd"])
    assert "hunter2" not in seen and "s3cret" not in seen
    assert not [k for k in set_map(calls[0]["cmd"]) if k.startswith("extraEnv")]


@pytest.mark.parametrize("how", ["option", "env"])
def test_a_named_secret_reaches_the_chart(
    calls: List[Dict[str, Any]], project: Path, monkeypatch: pytest.MonkeyPatch, how: str
) -> None:
    args = ["--env-from-secret", "pipes"] if how == "option" else []
    if how == "env":
        monkeypatch.setenv("PIPELINE_ENV_SECRET", "pipes")
    result = deploy(*BASE, *args)
    assert result.exit_code == 0, result.output
    assert set_map(calls[0]["cmd"])["extraEnvFrom[0].secretRef.name"] == "pipes"
    assert "Secret pipes; it must hold ORDERS_DB_URL, TRANSFORM_CONCURRENCY." in result.output
    assert "Not sent" not in result.output


def _last_helm(calls: List[Dict[str, Any]]) -> Dict[str, str]:
    return set_map([call["cmd"] for call in calls if call["cmd"][0] == "helm"][-1])


def test_variables_of_the_values_file_are_not_called_missing(
    calls: List[Dict[str, Any]], project: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (project / "deploy").mkdir()
    values = project / "deploy/values.yaml"
    values.write_text(
        "extraEnv: [{name: ORDERS_DB_URL, valueFrom: {secretKeyRef: {name: o, key: url}}}]\n"
    )
    result = deploy(*BASE)
    assert "Not sent to the cluster: TRANSFORM_CONCURRENCY." in result.output
    values.write_text("worker: {extraEnvFrom: [{secretRef: {name: mine}}]}\nextraEnv: 1\n")
    assert "come from the Secret mine; it must hold ORDERS_DB_URL" in deploy(*BASE).output
    sets = "extraEnvFrom[0].secretRef.name=given,worker.extraEnv[0].name=ORDERS_DB_URL"
    result = deploy(*BASE, "--set", sets)
    assert "the Secret mine and the Secret given; it must hold TRANSFORM_CONC" in result.output
    # A typed one is added to the project's list, one from .env gives way to it.
    values.write_text("extraEnvFrom: [{secretRef: {name: mine}}, {configMapRef: {name: c}}]\n")
    result = deploy(*BASE, "--env-from-secret", "pipes")
    assert _last_helm(calls)["extraEnvFrom[2].secretRef.name"] == "pipes"
    assert "come from the Secret mine and the ConfigMap c and the Secret pipes;" in result.output
    monkeypatch.setenv("PIPELINE_ENV_SECRET", "envs")
    result = deploy(*BASE)
    assert not [key for key in _last_helm(calls) if key.startswith("extraEnvFrom")]
    assert "come from the Secret mine and the ConfigMap c;" in result.output


def test_run_from_a_folder_below_reads_the_compose_file_that_compose_takes(
    project: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """It found no compose file there, and said that the containers get none of the variables."""
    (project / ".env").write_text(TEMPLATE.read_text())
    (project / ".env.pipelines").write_text("ORDERS_DB_URL=x\n")
    monkeypatch.chdir(project / "src")
    assert compose_env_note(Path(".")) is None

    (project / ".env").write_text("SHOP_URL=x\n")
    assert "The containers do not get SHOP_URL:" in str(compose_env_note(Path(".")))


def test_the_stack_loads_the_pipelines_from_the_folder_env_names() -> None:
    """`new pipeline` writes there; the compose file held `pipelines` whatever .env said."""
    services = yaml.safe_load((ROOT / "templates/docker-compose.yml").read_text())["services"]
    held = {
        name: (s.get("environment") or {}).get("PIPELINE_MODULE") for name, s in services.items()
    }
    assert {k: v for k, v in held.items() if v} == dict.fromkeys(
        ["reflow-manager", "api"], "${PIPELINE_MODULE:-pipelines}"
    )


def test_a_misspelt_setting_is_named(calls: List[Dict[str, Any]], project: Path) -> None:
    """Any REFLOWFY_, ANALYTICS_, ... name used to be taken for one that is sent."""
    (project / ".env").write_text("REFLOWFY_TRACE_STEP=false\n")
    assert "Not sent to the cluster: REFLOWFY_TRACE_STEP." in deploy(*BASE).output
    assert "do not get REFLOWFY_TRACE_STEP" in str(compose_env_note(project))


def test_a_variable_that_loses_to_the_charts_own_is_told_its_chart_value(
    calls: List[Dict[str, Any]], project: Path
) -> None:
    (project / ".env").write_text("DB_POOL_SIZE=9\nPIPELINE_MODULE=mine\n")
    output = deploy(*BASE).output
    assert "Not sent" not in output and "PIPELINE_MODULE (set reflowManager.pipelineModule)" in (
        output
    )
    assert "DB_POOL_SIZE (set reflowManager.dbPool.size and worker.dbPool.size)" in output
    output = deploy(*BASE, "--set", "worker.dbPool.size=9,reflowManager.pipelineModule=m").output
    assert "Not used by the cluster" not in output
    named = "worker.extraEnv[0].name=DB_POOL_SIZE,extraEnv[0].name=PIPELINE_MODULE"
    assert "Not used by the cluster" not in deploy(*BASE, "--set", named).output


def test_a_secret_with_no_known_names_is_only_named(tmp_path: Path) -> None:
    note = pipelines_env_note(tmp_path, "the Secret pipes")
    assert note == "The pipelines' variables come from the Secret pipes."


def test_compose_reads_the_pipelines_file_in_both_services_that_run_user_code() -> None:
    services = yaml.safe_load((ROOT / "templates/docker-compose.yml").read_text())["services"]
    for service in ("reflow-manager", "api"):
        assert services[service]["env_file"] == [
            {"path": ".env.pipelines", "required": False, "format": "raw"}
        ]


def test_run_names_what_the_containers_do_not_get(
    calls: List[Dict[str, Any]], project: Path
) -> None:
    result = runner.invoke(app, ["run"])
    assert result.exit_code == 0, result.output
    assert "do not get ORDERS_DB_URL, TRANSFORM_CONCURRENCY: put them in .env.pipelines" in (
        result.output
    )
    assert "hunter2" not in result.output and "env_file" not in result.output

    (project / ".env.pipelines").write_text("ORDERS_DB_URL=x\nTRANSFORM_CONCURRENCY=4\n")
    assert "do not get" not in runner.invoke(app, ["run"]).output


def test_an_older_compose_file_is_told_the_line_it_needs(project: Path) -> None:
    (project / "docker-compose.yml").write_text(
        "services: {api: {environment: {ORDERS_DB_URL: '${ORDERS_DB_URL}'}}}\n"
    )
    (project / ".env.pipelines").write_text("CRM_TOKEN=x\n")
    note = compose_env_note(project)
    assert note is not None and "do not get TRANSFORM_CONCURRENCY, CRM_TOKEN" in note
    assert "env_file: [{path: .env.pipelines, required: false, format: raw}]" in note
    # A setting init's file passes on and this one does not, when .env changes it.
    assert "CLICKHOUSE_CLUSTER" in note and "LOG_LEVEL" not in note
    (project / "docker-compose.yml").unlink()
    assert "ORDERS_DB_URL" in str(compose_env_note(project))


OWN = "# a comment\nPW=pa$word1\n  QUOTED='q'\nno equals sign\n=no name\nURL=x=${HOME}\nSET=file\n"


def _own_values(monkeypatch: pytest.MonkeyPatch, root: Path) -> Dict[str, str]:
    names = ("PW", "QUOTED", "URL", "SET")
    monkeypatch.setattr(os, "environ", {"SET": "shell", "HOME": "/me"})
    load_pipelines_env(root)
    return {name: os.environ.get(name, "") for name in names}


def test_a_dollar_in_a_value_is_the_same_for_the_cli_and_the_containers(
    project: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`pa$word1` was `pa` in the containers: the pipeline worked in `reflowfy test` only."""
    load_pipelines_env(project)  # no such file yet
    (project / ".env.pipelines").write_text(OWN)
    written = {"PW": "pa$word1", "QUOTED": "'q'", "URL": "x=${HOME}", "SET": "shell"}
    assert _own_values(monkeypatch, project) == written
    (project / ".env").write_text("")
    assert compose_env_note(project) is None


def test_an_older_compose_file_that_changes_a_value_is_told_so(
    project: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    compose = project / "docker-compose.yml"
    compose.write_text(compose.read_text().replace("format: raw", ""))
    (project / ".env").write_text("")
    assert compose_env_note(project) is None  # no file of the user's
    (project / ".env.pipelines").write_text("PLAIN=x\nCOST=5$\nSINGLE='pa$word'\n")
    assert compose_env_note(project) is None
    (project / ".env.pipelines").write_text(OWN)
    note = compose_env_note(project) or ""
    assert "PW, URL without the part from the $" in note and "format: raw" in note
    assert "word1" not in note
    # And the CLI goes on reading it as before.
    assert _own_values(monkeypatch, project)["QUOTED"] == "q"


def test_the_cli_reads_both_env_files(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    names = ("ENV_PROBE_A", "ENV_PROBE_B")
    for name in names:
        monkeypatch.delenv(name, raising=False)
    monkeypatch.chdir(tmp_path)
    (tmp_path / ".env").write_text("ENV_PROBE_A=env\n")
    (tmp_path / ".env.pipelines").write_text("ENV_PROBE_A=pipelines\nENV_PROBE_B=mine\n")
    main_file = ROOT / "cli/main.py"
    spec = importlib.util.spec_from_file_location("env_probe_cli_main", main_file)
    assert spec is not None and spec.loader is not None
    try:
        spec.loader.exec_module(importlib.util.module_from_spec(spec))
        assert [os.environ.get(n) for n in names] == ["env", "mine"]  # .env wins
    finally:
        for name in names:
            os.environ.pop(name, None)


@pytest.mark.parametrize("level, quiet", [("", True), ("INFO", True), (" debug ", False)])
def test_the_loading_log_is_kept_when_debugging(
    monkeypatch: pytest.MonkeyPatch, level: str, quiet: bool
) -> None:
    monkeypatch.setenv("LOG_LEVEL", level)
    log = logging.getLogger("reflowfy.core.pipeline_discovery")
    before = log.level
    with typer.Context(typer.main.get_command(app)) as ctx:
        quiet_loading(ctx)
        assert (log.level == logging.CRITICAL) == quiet
    assert log.level == before
