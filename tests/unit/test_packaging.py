"""Packaging smoke tests: what the wheel must carry, checked from the source tree.

A stale or missing entry here does not fail any other unit test — it shows up as
a consumer's type checker ignoring the package (no ``py.typed``) or as
``reflowfy deploy`` finding no chart, after the release is out.
"""

import asyncio
import re
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional

import httpx
import pytest
import uvicorn
import yaml
from typer.testing import CliRunner

import reflowfy

REPO_ROOT = Path(__file__).resolve().parents[2]
PACKAGE_DIR = REPO_ROOT / "reflowfy"
HELM_DIR = PACKAGE_DIR / "helm"
CHART_DIRS = sorted(p for p in HELM_DIR.iterdir() if (p / "Chart.yaml").exists())
EXPECTED_CHARTS = {"reflowfy", "reflowfy-api", "reflowfy-reflow-manager", "reflowfy-worker"}
CLI_COMMANDS = ["init", "new", "run", "build", "check", "deploy", "test", "version"]


def _pyproject() -> Dict[str, Any]:
    if sys.version_info >= (3, 11):
        import tomllib
    else:  # pragma: no cover
        tomllib = pytest.importorskip("tomli")
    return tomllib.loads((REPO_ROOT / "pyproject.toml").read_text())


def _manifest_lines() -> List[str]:
    text = (REPO_ROOT / "MANIFEST.in").read_text()
    return [ln.strip() for ln in text.splitlines() if ln.strip() and not ln.startswith("#")]


# --- PEP 561 ---------------------------------------------------------------------


def test_py_typed_marker_exists():
    assert (PACKAGE_DIR / "py.typed").is_file()


def test_py_typed_is_in_package_data():
    package_data = _pyproject()["tool"]["setuptools"]["package-data"]
    assert "py.typed" in package_data["reflowfy"]


def test_py_typed_is_in_manifest():
    assert "include reflowfy/py.typed" in _manifest_lines()


def test_installed_package_resolves_to_the_marker():
    """The imported package (editable or not) ships the marker next to __init__."""
    assert (Path(reflowfy.__file__).parent / "py.typed").is_file()


# --- Helm charts -----------------------------------------------------------------


def test_every_expected_chart_is_present():
    assert {p.name for p in CHART_DIRS} == EXPECTED_CHARTS


@pytest.mark.parametrize("chart", CHART_DIRS, ids=lambda p: p.name)
def test_chart_has_metadata_values_and_templates(chart: Path):
    meta = yaml.safe_load((chart / "Chart.yaml").read_text())
    assert meta["name"] == chart.name
    assert meta["apiVersion"] == "v2"
    assert meta.get("version")
    assert isinstance(yaml.safe_load((chart / "values.yaml").read_text()), dict)
    assert any((chart / "templates").glob("*.yaml"))


def test_umbrella_chart_version_tracks_the_package_version():
    meta = yaml.safe_load((HELM_DIR / "reflowfy" / "Chart.yaml").read_text())
    assert str(meta["version"]) == reflowfy.__version__
    assert str(meta["appVersion"]) == reflowfy.__version__


def test_umbrella_chart_dependencies_are_vendored():
    """`reflowfy deploy` runs offline: every declared dependency ships as a .tgz."""
    chart = HELM_DIR / "reflowfy"
    meta = yaml.safe_load((chart / "Chart.yaml").read_text())
    for dep in meta.get("dependencies", []):
        assert (chart / "charts" / f"{dep['name']}-{dep['version']}.tgz").is_file(), dep


def test_helm_charts_are_in_package_data_and_manifest():
    package_data = _pyproject()["tool"]["setuptools"]["package-data"]
    assert "**/*" in package_data["reflowfy.helm"]
    assert "recursive-include reflowfy/helm *" in _manifest_lines()


_helm = shutil.which("helm")
HELM_VALUES = (
    "kafka.sasl.password=smoke",
    "observability.otel.endpoint=http://collector:4318",
)
#: The settings of observability.otel.jobs, and what they become in the env.
TRACE_SETTINGS = [
    # 0 and false are settings; a blank slowJobSeconds is left out.
    (
        {"sampleRatio": "0", "keepErrors": "false"},
        {"SAMPLE_RATIO": "0", "KEEP_ERRORS": "false", "STEPS": "true", "MAX_BUFFERED_SPANS": "500"},
    ),
    # A blank sampleRatio is left out: the standard OTEL_TRACES_SAMPLER_ARG decides.
    (
        {"slowJobSeconds": "30", "steps": "false", "maxBufferedSpans": "50"},
        {
            "KEEP_ERRORS": "true",
            "SLOW_JOB_SECONDS": "30",
            "STEPS": "false",
            "MAX_BUFFERED_SPANS": "50",
        },
    ),
]


def _render(chart: Path, *values: str) -> "subprocess.CompletedProcess[str]":
    assert _helm is not None
    command = [_helm, "template", "smoke", str(chart), "--set", ",".join(values)]
    return subprocess.run(command, capture_output=True, text=True, timeout=120)


def _scraped(rules: List[Dict[str, Any]], pod: Dict[str, str]) -> Optional[Dict[str, str]]:
    """The target Prometheus's relabelling makes of a pod's discovered labels, or None."""
    labels = dict(pod)
    for rule in rules:
        value = ";".join(labels.get(name, "") for name in rule["source_labels"])
        match = re.fullmatch(str(rule.get("regex", "(.*)")), value)
        action = rule.get("action", "replace")
        if action == "replace" and match:
            # "$$" is the collector's escape for Prometheus's own "$"
            made = str(rule.get("replacement", "$$1")).replace("$$1", match[1])
            labels[rule["target_label"]] = made
        elif action != "replace" and bool(match) != (action == "keep"):
            return None
    return labels


def _check_telemetry(chart: Path) -> None:
    """The umbrella chart with its collector on: one of its own, closed, finding each
    service's metrics port, and refused without what it needs."""
    on = ("kafka.sasl.password=smoke", "telemetry.enabled=true")
    ready = (*on, "analytics.enabled=true", "clickhouse.endpoint=http://ch:8123")
    for values, said in (
        (on, "telemetry.enabled needs analytics.enabled"),
        ((*ready, "observability.otel.endpoint=http://apm:4318"), "a collector of its own"),
    ):
        refused = _render(chart, *values)
        assert refused.returncode != 0 and said in refused.stderr, refused.stderr

    collector_user = ("clickhouse.users.collector=otel", "clickhouse.collectorPassword=pw")
    rendered = _render(chart, *ready, *collector_user)
    assert rendered.returncode == 0, rendered.stderr
    documents = [d for d in yaml.safe_load_all(rendered.stdout) if d]
    named = {(d["kind"], d["metadata"]["name"]): d for d in documents}
    name = "smoke-otel-collector"
    assert named[("Secret", name)]["data"]["token"]
    assert set(named[("Secret", "smoke-clickhouse")]["data"]) == {"collector-password"}

    def env_of(deployment: Dict[str, Any]) -> Dict[str, Any]:
        [container] = deployment["spec"]["template"]["spec"]["containers"]
        return {e["name"]: e.get("value", e.get("valueFrom")) for e in container["env"]}

    token = {"secretKeyRef": {"name": name, "key": "token"}}
    collector = env_of(named[("Deployment", name)])
    assert collector["OTLP_TOKEN"] == token and collector["CLICKHOUSE_USER"] == "otel"
    password = collector["CLICKHOUSE_PASSWORD"]["secretKeyRef"]
    assert (password["name"], password["key"]) == ("smoke-clickhouse", "collector-password")

    config = yaml.safe_load(named[("ConfigMap", name)]["data"]["config.yaml"])
    http = config["receivers"]["otlp"]["protocols"]["http"]
    assert http["auth"] == {"authenticator": "bearertokenauth"}
    assert config["exporters"]["clickhouse"]["create_schema"] is False
    assert named[("Service", name)]["spec"]["ports"][0]["port"] == 4318

    [scrape] = config["receivers"]["prometheus"]["config"]["scrape_configs"]
    found: Dict[str, str] = {}
    for deployment in (d for d in documents if d["kind"] == "Deployment"):
        template = deployment["spec"]["template"]
        pod = {
            "__meta_kubernetes_pod_label_" + re.sub(r"[^a-zA-Z0-9_]", "_", key): value
            for key, value in template["metadata"]["labels"].items()
        }
        pod.update(
            __meta_kubernetes_pod_phase="Running",
            __meta_kubernetes_pod_container_init="false",
            __meta_kubernetes_pod_ip="10.0.0.1",
            __meta_kubernetes_pod_name="pod-1",
        )
        target = _scraped(scrape["relabel_configs"], pod)
        if target is None:
            continue
        found[target["job"]] = target["__address__"]
        assert target["instance"] == "pod-1"
        # The port it scrapes is one the service's container listens on.
        [container] = template["spec"]["containers"]
        ports = [f"10.0.0.1:{p['containerPort']}" for p in container["ports"]]
        assert target["__address__"] in ports, (target, ports)
        sent = env_of(deployment)
        assert sent["OTEL_EXPORTER_OTLP_ENDPOINT"] == f"http://{name}:4318"
        assert sent["OTLP_TOKEN"] == token
        assert sent["OTEL_EXPORTER_OTLP_HEADERS"] == "authorization=Bearer%20$(OTLP_TOKEN)"
        finished = {**pod, "__meta_kubernetes_pod_phase": "Succeeded"}
        assert _scraped(scrape["relabel_configs"], finished) is None
    assert set(found) == {"api", "reflow-manager", "worker"}


def _objects(*values: str, chart: Path = HELM_DIR / "reflowfy") -> list[dict[str, Any]]:
    """The objects the umbrella chart renders with these ``--set`` values."""
    rendered = _render(chart, "kafka.sasl.password=smoke", *values)
    assert rendered.returncode == 0, rendered.stderr
    return [d for d in yaml.safe_load_all(rendered.stdout) if d]


def _ingress(*values: str) -> list[dict[str, Any]]:
    return [d for d in _objects(*values) if d["kind"] == "Ingress"]


def _check_the_ingress_renders_only_for_the_hosts_given() -> None:
    assert _ingress() == []

    (both,) = _ingress(
        "ingress.apiHost=api.lab",
        "ingress.managerHost=manager.lab",
        "ingress.className=nginx",
        "ingress.tlsSecret=lab-tls",
    )
    spec = both["spec"]
    assert spec["ingressClassName"] == "nginx"
    assert spec["tls"] == [{"secretName": "lab-tls", "hosts": ["api.lab", "manager.lab"]}]
    backends = {r["host"]: r["http"]["paths"][0]["backend"]["service"] for r in spec["rules"]}
    assert backends == {  # both Services name their port "http"
        "api.lab": {"name": "smoke-api", "port": {"name": "http"}},
        "manager.lab": {"name": "smoke-reflow-manager", "port": {"name": "http"}},
    }
    # A pushed /run body is larger than ingress-nginx's 1 MB default.
    assert both["metadata"]["annotations"]["nginx.ingress.kubernetes.io/proxy-body-size"] == "0"

    (api_only,) = _ingress("ingress.apiHost=api.lab")
    assert [r["host"] for r in api_only["spec"]["rules"]] == ["api.lab"]
    assert "ingressClassName" not in api_only["spec"] and "tls" not in api_only["spec"]


def _check_the_notes_give_the_addresses_and_warn_about_a_missing_secret(tmp_path: Path) -> None:
    """helm prints NOTES.txt only when it installs, so a copy of the chart renders it into a
    ConfigMap. Without a cluster every Secret is missing."""
    chart = tmp_path / "chart"
    shutil.copytree(HELM_DIR / "reflowfy", chart)
    notes = (chart / "templates" / "NOTES.txt").read_text()
    (chart / "templates" / "notes.yaml").write_text(
        '{{- define "notes" }}' + notes + "{{ end -}}\n"
        "kind: ConfigMap\nmetadata: {name: notes}\n"
        'data: {text: {{ include "notes" . | quote }}}\n'
    )

    def text(*values: str) -> str:
        docs = _objects(*values, chart=chart)
        return next(d["data"]["text"] for d in docs if d["metadata"]["name"] == "notes")

    plain = text()
    assert "kubectl port-forward svc/smoke-api 8000:8000" in plain
    assert "kubectl port-forward svc/smoke-reflow-manager 8001:8001" in plain
    assert "WARNING" not in plain

    api_only = text("ingress.apiHost=api.lab")
    assert "http://api.lab" in api_only and "port-forward svc/smoke-api " not in api_only
    assert "kubectl port-forward svc/smoke-reflow-manager 8001:8001" in api_only
    assert "WARNING" not in api_only

    assert "WARNING" not in text("ingress.tlsSecret=lab-tls")  # no host: no Ingress

    tls = text("ingress.managerHost=manager.lab", "ingress.tlsSecret=lab-tls")
    assert "https://manager.lab" in tls
    assert 'WARNING: there is no Secret "lab-tls"' in tls
    assert "kubectl create secret tls lab-tls -n " in tls


def _service_pods() -> dict[str, dict[str, Any]]:
    """The pod specs of the two Deployments an Ingress or a Route sends requests to."""
    specs = {
        d["metadata"]["name"]: d["spec"]["template"]["spec"]
        for d in _objects()
        if d["kind"] == "Deployment"
    }
    return {name: specs[name] for name in ("smoke-api", "smoke-reflow-manager")}


def _check_the_users_variables_reach_every_service() -> None:
    """``deploy --env-from-secret`` (extraEnvFrom) and extraEnv, in each service's container."""
    services = {"smoke-api", "smoke-reflow-manager", "smoke-worker"}

    def containers(*values: str) -> dict[str, dict[str, Any]]:
        deployments = [d for d in _objects(*values) if d["kind"] == "Deployment"]
        pods = {d["metadata"]["name"]: d["spec"]["template"]["spec"] for d in deployments}
        assert services <= set(pods)
        return {name: pods[name]["containers"][0] for name in services}

    given = containers(
        "extraEnvFrom[0].secretRef.name=reflowfy-pipelines",
        "extraEnv[0].name=ORDERS_TABLE",
        "extraEnv[0].value=orders",
        "observability.logLevel=DEBUG",
    )
    for name, container in given.items():
        assert container["envFrom"] == [{"secretRef": {"name": "reflowfy-pipelines"}}], name
        env = [(e["name"], e.get("value")) for e in container["env"]]
        assert env.count(("ORDERS_TABLE", "orders")) == 1, name
        assert [value for key, value in env if key == "LOG_LEVEL"] == ["DEBUG"], name
    for name, container in containers().items():
        assert "envFrom" not in container, name


def _redirect_location(app: Any, path: str) -> str:
    """Where uvicorn, as the environment configures it, redirects an https client to when
    TLS ended at a proxy in front of it."""

    async def ask() -> httpx.Response:
        config = uvicorn.Config(app, log_config=None)
        config.load()
        transport = httpx.ASGITransport(app=config.loaded_app, client=("10.42.0.7", 1234))
        async with httpx.AsyncClient(transport=transport, base_url="http://api.lab") as client:
            return await client.get(path, headers={"X-Forwarded-Proto": "https"})

    answer = asyncio.run(ask())
    assert answer.status_code == 307, answer.text
    return answer.headers["location"]


def _check_redirects_keep_https_behind_a_tls_proxy(monkeypatch: pytest.MonkeyPatch) -> None:
    """A redirect to http:// made clients drop the token and get a 401."""
    from reflowfy.api.app import create_app
    from reflowfy.reflow_manager.app import app as manager

    monkeypatch.delenv("REFLOWFY_API_TOKEN", raising=False)
    pods = _service_pods()
    for name, app, path in (
        ("smoke-api", create_app(), "/pipelines/"),
        ("smoke-reflow-manager", manager, "/schedules/"),
    ):
        monkeypatch.delenv("FORWARDED_ALLOW_IPS", raising=False)
        assert _redirect_location(app, path).startswith("http://api.lab/")  # uvicorn's default
        env = {e["name"]: e.get("value") for e in pods[name]["containers"][0]["env"]}
        monkeypatch.setenv("FORWARDED_ALLOW_IPS", env["FORWARDED_ALLOW_IPS"])
        assert _redirect_location(app, path).startswith("https://api.lab/"), name


def _check_a_stopping_service_pod_waits_for_the_ingress_to_let_go() -> None:
    """Without the wait every deploy answered 502 for a second or two. The pod then has the
    time its service needs to stop: uvicorn's for the API; for the manager, handing its runs
    over (RUN_STOP_TIMEOUT_SECONDS) and its hooks (HOOK_TIMEOUT_SECONDS + 5)."""
    grace = {"smoke-api": 35, "smoke-reflow-manager": 120}
    stopping = {"smoke-api": 30, "smoke-reflow-manager": 20 + 60 + 5}
    for name, pod in _service_pods().items():
        command = pod["containers"][0]["lifecycle"]["preStop"]["exec"]["command"]
        assert command[0] == "sleep", name
        assert pod["terminationGracePeriodSeconds"] == grace[name], name
        assert grace[name] >= int(command[1]) + stopping[name], name


@pytest.mark.skipif(_helm is None, reason="helm is not on PATH")
@pytest.mark.parametrize("chart", CHART_DIRS, ids=lambda p: p.name)
@pytest.mark.parametrize("jobs, env", TRACE_SETTINGS, ids=["zeros", "blank-ratio"])
def test_helm_lint_and_template(
    chart: Path,
    jobs: Dict[str, str],
    env: Dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
):
    assert _helm is not None
    lint = subprocess.run([_helm, "lint", str(chart)], capture_output=True, text=True, timeout=120)
    assert lint.returncode == 0, lint.stdout + lint.stderr
    # The umbrella chart refuses to render with SASL on (its default) and no password,
    # by design; give it one. Subcharts ignore the value.
    values = [*HELM_VALUES, *(f"observability.otel.jobs.{k}={v}" for k, v in jobs.items())]
    rendered = _render(chart, *values)
    assert rendered.returncode == 0, rendered.stdout + rendered.stderr
    assert re.search(r"^kind: ", rendered.stdout, re.MULTILINE)
    found = re.findall(r"- name: REFLOWFY_TRACE_(\w+)\n\s+value: \"(.*)\"", rendered.stdout)
    if chart.name == "reflowfy":
        _check_the_ingress_renders_only_for_the_hosts_given()
        assert dict(found) == env and len(set(found)) == len(env)
        # The console's log links: only the API, and only when set.
        assert "KIBANA_URL" not in rendered.stdout
        linked = _render(chart, *values, "observability.kibanaUrl=https://kibana.example")
        assert linked.stdout.count("- name: KIBANA_URL") == 1
        assert re.search(r"KIBANA_URL\n\s+value: \"https://kibana.example\"", linked.stdout)
        _check_telemetry(chart)
        _check_redirects_keep_https_behind_a_tls_proxy(monkeypatch)
        _check_a_stopping_service_pod_waits_for_the_ingress_to_let_go()
        _check_the_users_variables_reach_every_service()
        _check_the_notes_give_the_addresses_and_warn_about_a_missing_secret(tmp_path)


# --- CLI -------------------------------------------------------------------------


def test_cli_help_lists_every_command():
    from reflowfy.cli.main import app

    result = CliRunner().invoke(app, ["--help"])

    assert result.exit_code == 0, result.output
    # Rich colours its output on CI (GITHUB_ACTIONS); "\x1b[1minit" has no \b before "init".
    plain = re.sub(r"\x1b\[[0-9;]*m", "", result.output)
    for command in CLI_COMMANDS:
        assert re.search(rf"\b{command}\b", plain), command


@pytest.mark.parametrize("command", CLI_COMMANDS[:-1])
def test_cli_subcommand_help_works(command: str):
    from reflowfy.cli.main import app

    result = CliRunner().invoke(app, [command, "--help"])

    assert result.exit_code == 0, result.output


def test_cli_version_matches_package():
    from reflowfy.cli.main import app

    result = CliRunner().invoke(app, ["--version"])

    assert result.exit_code == 0
    assert result.output.strip() == f"reflowfy {reflowfy.__version__}"


def test_console_script_points_at_the_typer_app():
    assert _pyproject()["project"]["scripts"]["reflowfy"] == "reflowfy.cli.main:app"
