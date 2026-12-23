"""`reflowfy deploy --platform kubernetes` for the stack under test.

There is no cluster to install into here, so helm is a stand-in that records its arguments:
the test checks that it would install the version this stack runs, and that `check` then looks
in the same namespace.
"""

import re
from pathlib import Path
from typing import Any

import yaml

from tests.cli import conftest as cli_harness
from tests.e2e.cli.test_cov_a_cli_commands import _tools
from tests.e2e_distributed.helpers import Manager

# The CLI harness's fixtures, shared rather than copied.
_scaffold = cli_harness._scaffold
base_env = cli_harness.base_env
cli_command = cli_harness.cli_command
import_root = cli_harness.import_root
project = cli_harness.project

CHART = Path(__file__).parents[2] / "reflowfy" / "helm" / "reflowfy"


def test_a_rancher_deploy_installs_the_version_that_is_running(
    project: Any, manager: Manager, tmp_path: Path
) -> None:
    called = tmp_path / "called"
    env = _tools(
        tmp_path, helm=f'echo "$@" >> {called}', oc=f'echo "oc $@" >> {called}', kubectl='echo "$@"'
    )
    options = "--registry reg.local --kafka k:9092 --no-kafka-sasl --namespace team"
    args = f"deploy --platform kubernetes --manager-host manager.lab --ingress-tls-secret lab-tls {options}".split()
    result = project.cli(*args, cwd=tmp_path, env=env)
    assert result.code == 0, str(result)
    ran = called.read_text()
    assert "oc expose" not in ran and "ingress.managerHost=manager.lab" in ran, ran
    assert "ingress.apiHost" not in ran, ran

    assert "ingress.tlsSecret=lab-tls" in ran, ran
    assert "Manager: https://manager.lab" in " ".join(result.text.split()), str(result)

    # The image it deploys is the version of the manager running on this stack...
    health = manager.http.get("/health").json()
    tag = re.search(r"reflowManager\.image\.tag=(\S+)", ran)
    assert tag and tag.group(1) == health["version"], ran
    # ...and the port-forward it prints for the API is the chart's service port.
    port = yaml.safe_load((CHART / "values.yaml").read_text())["api"]["service"]["port"]
    assert f"svc/reflowfy-api {port}:{port}" in " ".join(result.text.split()), str(result)

    check = project.cli("check", cwd=tmp_path, env={**env, "NAMESPACE": "team"})
    assert check.code == 0 and "-n team" in check.out, str(check)


def test_upgrading_to_the_running_version_keeps_the_databases_disk(
    project: Any, manager: Manager, tmp_path: Path
) -> None:
    """A release made by 1.1.16 has a 1Gi database; the chart's default is larger since."""
    called = tmp_path / "called"
    env = _tools(tmp_path, helm=f'echo "$@" >> {called}', kubectl="echo 1Gi")
    options = "--registry reg.local --kafka k:9092 --no-kafka-sasl --platform kubernetes"
    result = project.cli("deploy", *options.split(), cwd=tmp_path, env=env)
    assert result.code == 0, str(result)
    ran = called.read_text()
    assert "postgresql.primary.persistence.size=1Gi" in ran, ran
    assert f"worker.image.tag={manager.http.get('/health').json()['version']}" in ran, ran
    chart = yaml.safe_load((CHART / "values.yaml").read_text())
    assert chart["postgresql"]["primary"]["persistence"]["size"] != "1Gi"


def test_the_projects_values_file_reaches_a_deploy_of_the_running_version(
    project: Any, manager: Manager, tmp_path: Path
) -> None:
    """What the file sets is left to it; the images are still this stack's version."""
    called = tmp_path / "called"
    env = _tools(tmp_path, helm=f'echo "$@" >> {called}', kubectl="exit 0")
    (tmp_path / "deploy").mkdir()
    (tmp_path / "deploy/values.yaml").write_text(
        "worker: {keda: {enabled: true, minReplicaCount: 6}}"
    )
    options = "--registry reg.local --kafka k:9092 --no-kafka-sasl --platform kubernetes"
    result = project.cli(
        "deploy", *options.split(), cwd=tmp_path, env={**env, "KEDA_MAX_REPLICAS": "6"}
    )
    assert result.code == 0, str(result)
    ran = called.read_text()
    assert "-f deploy/values.yaml" in ran and "worker.keda.maxReplicaCount=6" in ran, ran
    assert "minReplicaCount=" not in ran and "worker.keda.enabled=" not in ran, ran
    assert f"worker.image.tag={manager.http.get('/health').json()['version']}" in ran, ran


def test_the_services_variables_reach_a_deploy_of_the_running_version(
    project: Any, manager: Manager, tmp_path: Path
) -> None:
    """The settings a pipeline needs around it, and the database's own Secret."""
    called = tmp_path / "called"
    env = _tools(tmp_path, helm=f'echo "$@" >> {called}', kubectl="exit 0")
    (tmp_path / "deploy").mkdir()
    (tmp_path / "deploy/values.yaml").write_text(
        "extraEnv: [{name: ORDERS_DB, valueFrom: {secretKeyRef: {name: orders, key: url}}}]\n"
        "worker: {nodeSelector: {disk: ssd}, keda: {enabled: true, idleReplicaCount: 0}}\n"
        "postgresql: {auth: {existingSecret: pg}}\n"
    )
    options = "--registry reg.local --kafka k:9092 --no-kafka-sasl --platform kubernetes --dry-run"
    result = project.cli(
        "deploy", *options.split(), cwd=tmp_path, env={**env, "POSTGRES_PASSWORD": "pw-dist"}
    )
    assert result.code == 0, str(result)
    shown = " ".join(result.text.split())
    assert "ORDERS_DB" in shown and "worker.nodeSelector.disk = ssd" in shown, shown
    assert "postgresql.auth.existingSecret = pg" in shown and "pw-dist" not in shown, shown
    ran = called.read_text()
    assert "postgresql.auth.password" not in ran, ran
    assert f"worker.image.tag={manager.http.get('/health').json()['version']}" in ran, ran
