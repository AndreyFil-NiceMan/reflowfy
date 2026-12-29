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
CHART = HELM_DIR / "reflowfy"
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


def test_the_wheel_holds_nothing_beside_the_package():
    """Dockerfile.base and docker-compose.yml landed right in site-packages."""
    package_data = _pyproject()["tool"]["setuptools"]["package-data"]
    assert not [glob for globs in package_data.values() for glob in globs if ".." in glob]


def test_py_typed_is_in_manifest():
    assert "include reflowfy/py.typed" in _manifest_lines()


def test_installed_package_resolves_to_the_marker():
    """The imported package (editable or not) ships the marker next to __init__."""
    assert (Path(reflowfy.__file__).parent / "py.typed").is_file()


# --- Helm charts -----------------------------------------------------------------


def test_the_only_chart_is_the_one_deploy_installs():
    assert [p.parent for p in HELM_DIR.glob("*/Chart.yaml")] == [CHART]


def test_chart_has_metadata_values_and_templates():
    meta = yaml.safe_load((CHART / "Chart.yaml").read_text())
    assert meta["name"] == CHART.name
    assert meta["apiVersion"] == "v2"
    assert meta.get("version")
    assert isinstance(yaml.safe_load((CHART / "values.yaml").read_text()), dict)
    assert any((CHART / "templates").glob("*.yaml"))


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


class _NoKeyTwice(yaml.SafeLoader):
    """YAML keeps the last of two equal keys in one map; strict tools refuse the manifest."""


def _map_without_a_key_twice(loader: _NoKeyTwice, node: yaml.MappingNode) -> Any:
    keys = [key.value for key, _ in node.value]
    assert len(keys) == len(set(keys)), keys
    return yaml.SafeLoader.construct_mapping(loader, node, deep=True)


_NoKeyTwice.add_constructor("tag:yaml.org,2002:map", _map_without_a_key_twice)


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
    docs = [d for d in yaml.load_all(rendered.stdout, _NoKeyTwice) if d]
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
        extraEnv:
          - {name: ORDERS_DB, valueFrom: {secretKeyRef: {name: orders, key: url}}}
          - {name: REGION, value: eu}
          - {name: LOG_JSON, value: "false"}
        extraEnvFrom: [{secretRef: {name: pipelines}}]
        observability: {logLevel: WARNING}
        reflowManager: {logLevel: DEBUG}
        worker:
          extraEnv: [{name: REGION, value: us}, {name: DATABASE_PASSWORD, value: mine}]
          extraEnvFrom: [{configMapRef: {name: more}}]
        """,
    )
    for service in ("api", "reflow-manager", "worker"):
        variables = _variables(objects, service)
        assert variables["ORDERS_DB"] == {"secretKeyRef": {"name": "orders", "key": "url"}}
        assert variables["REGION"] == ("us" if service == "worker" else "eu")
        assert variables["LOG_JSON"] == "false"
        level = "DEBUG" if service == "reflow-manager" else "WARNING"
        assert variables["LOG_LEVEL"] == level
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


def _check_history_and_the_users_own_volumes(tmp_path: Path) -> None:
    objects = _render_file(
        tmp_path,
        """
        analytics: {enabled: true, maxResultRows: 2000000}
        clickhouse: {endpoint: 'https://ch:8443', caSecret: ca}
        telemetry: {enabled: true, collector: {tolerations: [{key: etl}]}}
        reflowManager:
          extraVolumes: [{name: mine, emptyDir: {}}]
          extraVolumeMounts: [{name: mine, mountPath: /mine}]
        """,
    )
    pod = _pod(objects, "reflow-manager")["spec"]
    assert [v["name"] for v in pod["volumes"]] == ["clickhouse-ca", "mine"]
    mounted = [m["name"] for m in pod["containers"][0]["volumeMounts"]]
    assert mounted == ["clickhouse-ca", "mine"]
    # Not 2e+06, which the manager cannot read: a number of a file is a float for Helm.
    assert _variables(objects, "reflow-manager")["ANALYTICS_MAX_RESULT_ROWS"] == "2000000"
    blank = _render_file(
        tmp_path,
        "analytics: {enabled: true, retentionDays: , maxHoldHours: 0}\n"
        "clickhouse: {endpoint: 'https://ch:8443'}\n"
        "observability: {elasticLog: {url: 'http://es', username: 12345678, flushDocs: ,"
        " flushSeconds: , queueMax: }}\n"
        "worker: {dbPool: {size: , maxOverflow: 0}, image: {tag: 20261223}}\n",
    )
    variables = _variables(blank, "reflow-manager")
    assert variables["ANALYTICS_RETENTION_DAYS"] == ""  # the manager's default, not 0 days
    assert variables["ANALYTICS_MAX_HOLD_HOURS"] == "0"
    variables = _variables(blank, "worker")
    assert variables["DB_MAX_OVERFLOW"] == "0" and variables["ELASTIC_LOG_USERNAME"] == "12345678"
    # A blank one of these would stop the service at its start: int("").
    left_out = {"DB_POOL_SIZE", "ELASTIC_LOG_FLUSH_DOCS", "ELASTIC_LOG_FLUSH_SECONDS"}
    assert not (left_out | {"ELASTIC_LOG_QUEUE_MAX"}) & set(variables)
    assert _pod(blank, "worker")["spec"]["containers"][0]["image"].endswith(":20261223")
    assert _pod(objects, "otel-collector")["spec"]["tolerations"] == [{"key": "etl"}]


def _check_the_collector_pulls_from_a_private_registry(tmp_path: Path) -> None:
    """It has the settings of every pod, as the services do."""
    objects = _render_file(
        tmp_path,
        "analytics: {enabled: true}\ntelemetry: {enabled: true}\n"
        "clickhouse: {endpoint: 'https://ch:8443'}\n"
        "global: {imagePullSecrets: [{name: reg}]}\n"
        "podSecurityContext: {runAsNonRoot: true}\n"
        "securityContext: {allowPrivilegeEscalation: false}\n"
        "hostAliases: [{ip: 10.0.0.5, hostnames: [ch]}]\n",
    )
    for name in ("otel-collector", "api"):
        pod = _pod(objects, name)["spec"]
        assert pod["imagePullSecrets"] == [{"name": "reg"}], name
        assert pod["securityContext"] == {"runAsNonRoot": True}
        assert pod["hostAliases"] == [{"ip": "10.0.0.5", "hostnames": ["ch"]}]
        assert pod["containers"][0]["securityContext"] == {"allowPrivilegeEscalation": False}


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
    docs = _objects(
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


def _check_a_switch_for_a_kafka_there_is_not_does_nothing(tmp_path: Path) -> None:
    """It pointed every service at a <release>-kafka that nobody creates."""
    objects = _render_file(tmp_path, "kafka: {enabled: true, external: {bootstrapServers: k:1}}")
    for service in ("api", "reflow-manager", "worker"):
        assert _variables(objects, service)["KAFKA_BOOTSTRAP_SERVERS"] == "k:1", service


def _check_a_service_gets_a_cluster_token_only_when_asked(tmp_path: Path) -> None:
    """Kubernetes mounts one in every pod that does not refuse it. The collector lists pods."""
    objects = _render_file(
        tmp_path,
        "analytics: {enabled: true}\ntelemetry: {enabled: true}\n"
        "clickhouse: {endpoint: 'https://ch:8443'}\n"
        "reflowManager: {automountServiceAccountToken: true}\n",
    )
    names = ("api", "reflow-manager", "worker", "otel-collector")
    mounted = {n: _pod(objects, n)["spec"].get("automountServiceAccountToken") for n in names}
    assert mounted == {
        "api": False,
        "reflow-manager": True,
        "worker": False,
        "otel-collector": True,
    }


def _check_the_manager_asks_kafka_about_the_workers_group(tmp_path: Path) -> None:
    """Its health report asked about the default group, which a Kafka with ACLs refuses."""
    objects = _render_file(tmp_path, "kafka: {groupId: team-a, topic: jobs}")
    manager, worker = (
        {k: v for k, v in _variables(objects, service).items() if k.startswith("KAFKA_")}
        for service in ("reflow-manager", "worker")
    )
    assert manager["KAFKA_GROUP_ID"] == "team-a"
    assert manager == worker


def _check_the_api_starts_while_kafka_is_down(tmp_path: Path) -> None:
    """The API never talks to Kafka; waiting for it kept the console closed in an outage."""
    objects = _render_file(tmp_path, "")
    scripts = {
        name: _pod(objects, name)["spec"]["initContainers"][0]["command"][-1]
        for name in ("api", "reflow-manager", "worker")
    }
    assert "Waiting for ReflowManager" in scripts["api"]
    assert [name for name, script in scripts.items() if "Kafka" in script] == [
        "reflow-manager",
        "worker",
    ]


def _check_a_misspelled_setting_is_refused() -> None:
    assert _helm is not None
    _objects("kafka.sasl.username=123")  # --set makes a number of it
    for wrong, answer in (
        ("worker.replicaCout=3", "replicaCout"),
        ("worker.keda.lagTreshold=3", "lagTreshold"),
        ("workers.replicaCount=3", "workers"),
        ("fullnameOverride=mine", "fullnameOverride"),  # accepted before, and did nothing
        ("worker.keda.enabled=yes", "worker"),
        ("analytics.maxHoldHours=1.5", "maxHoldHours"),  # the manager reads whole numbers
        ("analytics.retentionDays=0", "retentionDays"),  # and refuses to start with this one
        ("api.service.nodePort=010", "nodePort"),  # 8 for Helm
        ("worker.jobTimeoutSeconds=1h", "jobTimeoutSeconds"),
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
    assert known - documented == {"kafka.enabled"}  # a switch that older files may have

    text = "".join(p.read_text() for p in (chart / "templates").iterdir())
    used = {key[len(".Values.") :] for key in re.findall(r"\.Values(?:\.\w+)+", text)}
    assert {key for key in used - known if key.split(".")[0] not in is_open} == set()


@pytest.mark.skipif(_helm is None, reason="helm is not on PATH")
@pytest.mark.parametrize("jobs, env", TRACE_SETTINGS, ids=["zeros", "blank-ratio"])
def test_helm_lint_and_template(
    jobs: Dict[str, str],
    env: Dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
):
    assert _helm is not None
    lint = subprocess.run([_helm, "lint", str(CHART)], capture_output=True, text=True, timeout=120)
    assert lint.returncode == 0, lint.stdout + lint.stderr
    # The chart refuses to render with SASL on (its default) and no password, by design.
    values = [*HELM_VALUES, *(f"observability.otel.jobs.{k}={v}" for k, v in jobs.items())]
    rendered = _render(CHART, *values)
    assert rendered.returncode == 0, rendered.stdout + rendered.stderr
    assert re.search(r"^kind: ", rendered.stdout, re.MULTILINE)
    found = re.findall(r"- name: REFLOWFY_TRACE_(\w+)\n\s+value: \"(.*)\"", rendered.stdout)
    _check_the_ingress_renders_only_for_the_hosts_given()
    assert dict(found) == env and len(set(found)) == len(env)
    # The console's log links: only the API, and only when set.
    assert "KIBANA_URL" not in rendered.stdout
    linked = _render(CHART, *values, "observability.kibanaUrl=https://kibana.example")
    assert linked.stdout.count("- name: KIBANA_URL") == 1
    assert re.search(r"KIBANA_URL\n\s+value: \"?https://kibana.example", linked.stdout)
    _check_telemetry(CHART)
    _check_redirects_keep_https_behind_a_tls_proxy(monkeypatch)
    _check_a_stopping_service_pod_waits_for_the_ingress_to_let_go()
    _check_the_users_variables_reach_every_service()
    _check_the_notes_give_the_addresses_and_warn_about_a_missing_secret(tmp_path)
    _check_a_projects_variables_reach_its_services(tmp_path)
    _check_pods_go_where_the_values_say(tmp_path)
    _check_history_and_the_users_own_volumes(tmp_path)
    _check_the_collector_pulls_from_a_private_registry(tmp_path)
    _check_a_fixed_port_only_where_kubernetes_takes_one(tmp_path)
    _check_keda_takes_every_setting(tmp_path)
    _check_postgres_takes_an_existing_secret(tmp_path)
    _check_a_switch_for_a_kafka_there_is_not_does_nothing(tmp_path)
    _check_a_service_gets_a_cluster_token_only_when_asked(tmp_path)
    _check_the_api_starts_while_kafka_is_down(tmp_path)
    _check_the_manager_asks_kafka_about_the_workers_group(tmp_path)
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
