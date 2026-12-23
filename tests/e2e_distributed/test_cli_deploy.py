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
