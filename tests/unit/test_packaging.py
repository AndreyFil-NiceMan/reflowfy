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
