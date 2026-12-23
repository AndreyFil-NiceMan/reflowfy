"""Packaging smoke tests: what the wheel must carry, checked from the source tree.

A stale or missing entry here does not fail any other unit test — it shows up as
a consumer's type checker ignoring the package (no ``py.typed``) or as
``reflowfy deploy`` finding no chart, after the release is out.
"""

import asyncio
import json
import re
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Any, Dict, List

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


def _render(*values: str, chart: Path = HELM_DIR / "reflowfy") -> list[dict[str, Any]]:
    """The objects the umbrella chart renders with these ``--set`` values."""
    assert _helm is not None
    args = [_helm, "template", "smoke", str(chart)]
    for value in ("kafka.sasl.password=smoke", *values):
        args += ["--set", value]
    rendered = subprocess.run(args, capture_output=True, text=True, timeout=120)
    assert rendered.returncode == 0, rendered.stderr
    return [d for d in yaml.safe_load_all(rendered.stdout) if d]


def _ingress(*values: str) -> list[dict[str, Any]]:
    return [d for d in _render(*values) if d["kind"] == "Ingress"]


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
        docs = _render(*values, chart=chart)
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
        for d in _render()
        if d["kind"] == "Deployment"
    }
    return {name: specs[name] for name in ("smoke-api", "smoke-reflow-manager")}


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
    """Without the wait every deploy answered 502 for a second or two."""
    for name, pod in _service_pods().items():
        command = pod["containers"][0]["lifecycle"]["preStop"]["exec"]["command"]
        assert command[0] == "sleep", name
        assert pod["terminationGracePeriodSeconds"] == 30 + int(command[1]), name


def _render_file(tmp_path: Path, text: str) -> dict[tuple[str, str], dict[str, Any]]:
    """The rendered objects by kind and name, for these settings in a values file."""
    path = tmp_path / "values.yaml"
    path.write_text(text)
    assert _helm is not None
    rendered = subprocess.run(
        [_helm, "template", "smoke", str(HELM_DIR / "reflowfy"), "-f", str(path)]
        + ["--set", "kafka.sasl.password=smoke"],
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert rendered.returncode == 0, rendered.stderr
    docs = [d for d in yaml.safe_load_all(rendered.stdout) if d]
    return {(d["kind"], d["metadata"]["name"]): d for d in docs}


def _variables(objects: dict[tuple[str, str], dict[str, Any]], service: str) -> dict[str, Any]:
    container = _pod(objects, service)["spec"]["containers"][0]
    names = [item["name"] for item in container["env"]]
    assert len(names) == len(set(names)), names  # an upgrade loses one of two with the same name
    return {item["name"]: item.get("value", item.get("valueFrom")) for item in container["env"]}


def _pod(objects: dict[tuple[str, str], dict[str, Any]], service: str) -> dict[str, Any]:
    return objects["Deployment", f"smoke-{service}"]["spec"]["template"]


def _check_a_projects_variables_reach_its_services(tmp_path: Path) -> None:
    """What `secret("ORDERS_DB")` reads needed a `kubectl set env` after each first deploy."""
    objects = _render_file(
        tmp_path,
        """
        env:
          - {name: ORDERS_DB, valueFrom: {secretKeyRef: {name: orders, key: url}}}
          - {name: REGION, value: eu}
          - {name: LOG_JSON, value: "false"}
        envFrom: [{secretRef: {name: pipelines}}]
        reflowManager: {logLevel: DEBUG}
        worker:
          env: [{name: REGION, value: us}, {name: DATABASE_PASSWORD, value: mine}]
          envFrom: [{configMapRef: {name: more}}]
        """,
    )
    for service in ("api", "reflow-manager", "worker"):
        variables = _variables(objects, service)
        assert variables["ORDERS_DB"] == {"secretKeyRef": {"name": "orders", "key": "url"}}
        assert variables["REGION"] == ("us" if service == "worker" else "eu")
        assert variables["LOG_JSON"] == "false" and variables["LOG_LEVEL"] == "DEBUG"
        sources = _pod(objects, service)["spec"]["containers"][0]["envFrom"]
        assert {"secretRef": {"name": "pipelines"}} in sources
        assert ({"configMapRef": {"name": "more"}} in sources) == (service == "worker")
    worker = list(_variables(objects, "worker"))
    # $(DATABASE_PASSWORD) is filled in only from a variable that stands before it.
    assert worker.index("DATABASE_PASSWORD") < worker.index("DATABASE_URL")
    assert _variables(objects, "worker")["DATABASE_PASSWORD"] == "mine"


def _check_pods_go_where_the_values_say(tmp_path: Path) -> None:
    settings = """
      podAnnotations: {team/owner: data}
      podLabels: {team: data, app: not-this-one}
      nodeSelector: {disk: ssd}
      tolerations: [{key: gpu, operator: Exists}]
      affinity: {nodeAffinity: {}}
      serviceAccountName: runner
      extraVolumes: [{name: ca, secret: {secretName: ca}}]
      extraVolumeMounts: [{name: ca, mountPath: /ca}]
    """
    services = {"api": "api", "reflowManager": "reflow-manager", "worker": "worker"}
    objects = _render_file(tmp_path, "\n".join(f"{key}:{settings}" for key in services))
    for service in services.values():
        pod = _pod(objects, service)
        assert pod["metadata"]["annotations"] == {"team/owner": "data"}
        assert pod["metadata"]["labels"]["team"] == "data"
        # The Service finds the pods by this label.
        assert pod["metadata"]["labels"]["app"] == f"reflowfy-{service}"
        spec = pod["spec"]
        assert spec["nodeSelector"] == {"disk": "ssd"} and spec["serviceAccountName"] == "runner"
        assert spec["tolerations"][0]["key"] == "gpu" and "nodeAffinity" in spec["affinity"]
        assert spec["volumes"] == [{"name": "ca", "secret": {"secretName": "ca"}}]
        assert spec["containers"][0]["volumeMounts"] == [{"name": "ca", "mountPath": "/ca"}]


def _check_a_fixed_port_only_where_kubernetes_takes_one(tmp_path: Path) -> None:
    for service_type, port in (("NodePort", 30123), ("ClusterIP", None)):
        settings = f"{{service: {{type: {service_type}, nodePort: 30123}}}}"
        objects = _render_file(tmp_path, f"api: {settings}\nreflowManager: {settings}\n")
        for name in ("smoke-api", "smoke-reflow-manager"):
            assert objects["Service", name]["spec"]["ports"][0].get("nodePort") == port, name


def _check_keda_takes_every_setting(tmp_path: Path) -> None:
    plain = _render_file(tmp_path, "worker: {keda: {enabled: true}}")
    spec = plain["ScaledObject", "smoke-worker"]["spec"]
    assert not {"fallback", "advanced", "idleReplicaCount", "initialCooldownPeriod"} & set(spec)
    assert [t["type"] for t in spec["triggers"]] == ["kafka"]
    assert "activationLagThreshold" not in spec["triggers"][0]["metadata"]

    objects = _render_file(
        tmp_path,
        """
        worker:
          keda:
            enabled: true
            minReplicaCount: 2
            idleReplicaCount: 0
            lagThreshold: 1000000
            activationLagThreshold: 5
            initialCooldownPeriod: 300
            fallback: {failureThreshold: 3, replicas: 5}
            behavior: {scaleDown: {stabilizationWindowSeconds: 600}}
            annotations: {autoscaling.keda.sh/paused: "true"}
            triggerMetadata: {offsetResetPolicy: earliest, consumerGroup: other}
            extraTriggers: [{type: cron, metadata: {desiredReplicas: "3"}}]
        """,
    )
    scaled = objects["ScaledObject", "smoke-worker"]
    assert scaled["metadata"]["annotations"] == {"autoscaling.keda.sh/paused": "true"}
    spec = scaled["spec"]
    assert spec["idleReplicaCount"] == 0 and spec["initialCooldownPeriod"] == 300
    assert spec["fallback"] == {"failureThreshold": 3, "replicas": 5}
    behavior = spec["advanced"]["horizontalPodAutoscalerConfig"]["behavior"]
    assert behavior == {"scaleDown": {"stabilizationWindowSeconds": 600}}
    kafka, cron = spec["triggers"]
    assert kafka["metadata"]["lagThreshold"] == "1000000"  # not 1e+06, which KEDA cannot read
    assert kafka["metadata"]["activationLagThreshold"] == "5"
    assert kafka["metadata"]["offsetResetPolicy"] == "earliest"
    assert kafka["metadata"]["consumerGroup"] == "other"
    assert kafka["authenticationRef"]["name"] == "smoke-kafka-trigger-auth"
    assert cron["type"] == "cron"


def _check_postgres_takes_an_existing_secret(tmp_path: Path) -> None:
    docs = _render(
        "postgresql.auth.existingSecret=mine", "postgresql.route.enabled=true",
        "postgresql.tls.enabled=true",
    )  # fmt: skip
    objects = {(d["kind"], d["metadata"]["name"]): d for d in docs}
    assert any(kind == "Route" for kind, _ in objects)  # refused with the chart's own password
    for service in ("reflow-manager", "worker"):
        password = _variables(objects, service)["DATABASE_PASSWORD"]
        assert password == {"secretKeyRef": {"name": "mine", "key": "password"}}
    # The PostgreSQL chart takes a template here, so both must read the same name.
    text = "postgresql: {auth: {existingSecret: '{{ .Release.Name }}-pg'}}"
    named = _render_file(tmp_path, text)
    password = _variables(named, "worker")["DATABASE_PASSWORD"]
    assert password["secretKeyRef"]["name"] == "smoke-pg"
    assert ("Secret", "smoke-postgresql") not in objects


def _check_a_misspelled_setting_is_refused() -> None:
    assert _helm is not None
    _render("kafka.sasl.username=123")  # --set makes a number of it
    for wrong, answer in (
        ("worker.replicaCout=3", "replicaCout"),
        ("worker.keda.lagTreshold=3", "lagTreshold"),
        ("workers.replicaCount=3", "workers"),
        ("worker.keda.enabled=yes", "worker"),
    ):
        args = [_helm, "template", "smoke", str(HELM_DIR / "reflowfy"), "--set", wrong]
        done = subprocess.run(args, capture_output=True, text=True, timeout=120)
        assert done.returncode != 0 and answer in done.stderr, done.stderr


def _schema_keys(schema: dict[str, Any], prefix: str = "") -> set[str]:
    """Every setting the schema names. One without ``additionalProperties: false`` is open:
    what stands below it is not Reflowfy's to list."""
    keys: set[str] = set()
    for name, below in schema.get("properties", {}).items():
        keys.add(prefix + name)
        if below.get("additionalProperties") is False:
            keys |= _schema_keys(below, f"{prefix}{name}.")
    return keys


def test_the_schema_knows_every_setting_of_the_chart():
    """A setting missing from the schema would be refused as a misspelled one."""
    chart = HELM_DIR / "reflowfy"
    schema = json.loads((chart / "values.schema.json").read_text())
    assert schema["additionalProperties"] is False
    known = _schema_keys(schema)
    is_open = {"postgresql", "global"}

    def keys(values: dict[str, Any], prefix: str = "") -> set[str]:
        found: set[str] = set()
        for name, value in values.items():
            found.add(prefix + name)
            if isinstance(value, dict) and any(k.startswith(f"{prefix}{name}.") for k in known):
                found |= keys(value, f"{prefix}{name}.")
        return found

    documented = keys(yaml.safe_load((chart / "values.yaml").read_text()))
    assert documented <= known, documented - known
    # Asked for by the templates only: Helm's usual pair, and a switch for a Kafka there is not.
    assert known - documented == {"nameOverride", "fullnameOverride", "kafka.enabled"}

    text = "".join(p.read_text() for p in (chart / "templates").iterdir())
    used = {key[len(".Values.") :] for key in re.findall(r"\.Values(?:\.\w+)+", text)}
    assert {key for key in used - known if key.split(".")[0] not in is_open} == set()


@pytest.mark.skipif(_helm is None, reason="helm is not on PATH")
@pytest.mark.parametrize("chart", CHART_DIRS, ids=lambda p: p.name)
def test_helm_lint_and_template(chart: Path, monkeypatch: pytest.MonkeyPatch, tmp_path: Path):
    assert _helm is not None
    lint = subprocess.run([_helm, "lint", str(chart)], capture_output=True, text=True, timeout=120)
    assert lint.returncode == 0, lint.stdout + lint.stderr
    # The umbrella chart refuses to render with SASL on (its default) and no password,
    # by design; give it one. Subcharts ignore the value.
    rendered = subprocess.run(
        [_helm, "template", "smoke", str(chart), "--set", "kafka.sasl.password=smoke"],
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert rendered.returncode == 0, rendered.stdout + rendered.stderr
    assert re.search(r"^kind: ", rendered.stdout, re.MULTILINE)
    if chart.name == "reflowfy":
        _check_the_ingress_renders_only_for_the_hosts_given()
        _check_redirects_keep_https_behind_a_tls_proxy(monkeypatch)
        _check_a_stopping_service_pod_waits_for_the_ingress_to_let_go()
        _check_the_notes_give_the_addresses_and_warn_about_a_missing_secret(tmp_path)
        _check_a_projects_variables_reach_its_services(tmp_path)
        _check_pods_go_where_the_values_say(tmp_path)
        _check_a_fixed_port_only_where_kubernetes_takes_one(tmp_path)
        _check_keda_takes_every_setting(tmp_path)
        _check_postgres_takes_an_existing_secret(tmp_path)
        _check_a_misspelled_setting_is_refused()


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
