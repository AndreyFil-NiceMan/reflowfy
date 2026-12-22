"""Plan row 11: run / build / check / deploy, without their tools and with fake ones.

A fake tool is a script on PATH that appends its argv to tools.jsonl in the project and
exits with FAKE_EXIT (default 0), so the exact commands are checked without Docker or a
cluster.
"""

import json
import stat
import sys

import pytest

FAKE = """#!{python}
import json, os, sys
with open(os.path.join(os.getcwd(), "tools.jsonl"), "a") as out:
    out.write(json.dumps([os.path.basename(sys.argv[0]), *sys.argv[1:]]) + "\\n")
# Keep what a values file passed with -f held: deploy deletes it once helm returns.
for flag, value in zip(sys.argv[1:], sys.argv[2:]):
    if flag == "-f" and os.path.isfile(value):
        with open(os.path.join(os.getcwd(), "values_files.txt"), "a") as out:
            out.write(open(value).read() + "\\n")
sys.exit(int(os.environ.get("FAKE_EXIT", "0")))
"""


@pytest.fixture
def bin_dir(tmp_path):
    path = tmp_path / "bin"
    path.mkdir()
    return path


def fake(bin_dir, *names):
    for name in names:
        script = bin_dir / name
        script.write_text(FAKE.format(python=sys.executable))
        script.chmod(script.stat().st_mode | stat.S_IEXEC)


def calls(project):
    path = project.path / "tools.jsonl"
    return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []


def only(bin_dir, **extra):
    """PATH holding nothing but the fake tools."""
    return {"PATH": str(bin_dir), **extra}


#: The scaffolded .env names no Kafka: a deploy says which.
DEPLOY = ["deploy", "--registry", "r.local", "--namespace", "ns", "--kafka", "k:9092"]


def lock(project):
    (project.path / "uv.lock").write_text("version = 1\n")


@pytest.mark.parametrize(
    "args, tool",
    [
        (["run"], "docker"),
        (["run", "--build"], "docker"),
        (["build", "--registry", "r.local"], "docker"),
        (["check"], "kubectl"),
        (DEPLOY, "helm"),
    ],
)
def test_a_missing_tool_is_named_not_a_traceback(project, bin_dir, args, tool):
    lock(project)
    result = project.cli(*args, env=only(bin_dir))
    assert result.code == 1, str(result)
    assert f"'{tool}' was not found on PATH" in result.out
    assert "Traceback" not in result.text


PORTS = [  # asked for the addresses it prints
    ["docker", "compose", "port", "api", "8000"],
    ["docker", "compose", "port", "reflow-manager", "8001"],
]


def test_run_calls_docker_compose(project, bin_dir):
    fake(bin_dir, "docker")
    result = project.cli("run", "-d", env=only(bin_dir))
    assert result.code == 0, str(result)
    assert calls(project) == [["docker", "compose", "up", "-d"], *PORTS]


def test_run_build_rebuilds_first(project, bin_dir):
    lock(project)
    fake(bin_dir, "docker")
    result = project.cli("run", "--build", "-d", env=only(bin_dir))
    assert result.code == 0, str(result)
    assert calls(project) == [
        ["docker", "image", "inspect", "reflowfy-base:latest"],
        ["docker", "compose", "build"],
        ["docker", "compose", "up", "-d"],
        *PORTS,
    ]


def test_run_passes_composes_failure_on(project, bin_dir):
    fake(bin_dir, "docker")
    result = project.cli("run", "-d", env=only(bin_dir, FAKE_EXIT="3"))
    assert result.code == 3, str(result)
    assert "docker compose up failed (exit 3)" in result.out


def test_run_build_without_a_lock_says_how_to_make_one(project, bin_dir):
    fake(bin_dir, "docker")
    result = project.cli("run", "--build", env=only(bin_dir))
    assert result.code == 1, str(result)
    assert "uv.lock" in result.out
    assert calls(project) == []


def test_check_lists_the_pods_and_passes_kubectls_exit_code_on(project, bin_dir):
    fake(bin_dir, "kubectl")
    ok = project.cli("check", env=only(bin_dir))
    assert ok.code == 0, str(ok)
    # In the namespace `deploy` installs into: NAMESPACE of the scaffolded .env.
    assert calls(project) == [
        ["kubectl", "get", "pods", "-l", "app.kubernetes.io/instance=reflowfy", "-n", "reflowfy"]
    ]
    failed = project.cli("check", env=only(bin_dir, FAKE_EXIT="1"))
    assert failed.code == 1, str(failed)


def _helm(project):
    (helm,) = [c for c in calls(project) if c[0] == "helm"]
    return helm


def _sets(helm):
    return {
        helm[i + 1].split("=", 1)[0]: helm[i + 1].split("=", 1)[1]
        for i, a in enumerate(helm)
        if a == "--set"
    }


def test_deploy_turns_flags_into_helm_values_and_masks_secrets(project, bin_dir):
    fake(bin_dir, "helm", "oc")
    result = project.cli(
        "deploy",
        "--registry",
        "r.local",
        "--project",
        "team",
        "--namespace",
        "data-ns",
        "--kafka",
        "broker:9092",
        "--no-keda",
        "--workers",
        "4",
        env=only(bin_dir, POSTGRES_PASSWORD="pg-very-secret", KAFKA_SASL_PASSWORD="kafka-secret"),
    )
    assert result.code == 0, str(result)
    helm = _helm(project)
    assert helm[1:3] == ["upgrade", "--install"]
    assert "--namespace" in helm and helm[helm.index("--namespace") + 1] == "data-ns"
    values = _sets(helm)
    assert values["worker.keda.enabled"] == "false"
    assert values["worker.replicaCount"] == "4"
    assert any(v == "broker:9092" for v in values.values())
    assert any("r.local" in v for v in values.values())
    # The real values reach helm in a values file, not on its command line, and the
    # printed command hides them.
    assert "pg-very-secret" not in " ".join(helm)
    values_files = (project.path / "values_files.txt").read_text()
    assert "pg-very-secret" in values_files
    assert "pg-very-secret" not in result.text and "kafka-secret" not in result.text
    assert "<secret values file>" in result.out
    assert ["oc", "expose", "svc/reflowfy-api", "--name=reflowfy-api", "-n", "data-ns"] in calls(
        project
    )


def test_deploy_with_keda(project, bin_dir):
    fake(bin_dir, "helm", "oc")
    result = project.cli(
        *DEPLOY,
        "--keda",
        "--keda-min",
        "1",
        "--keda-max",
        "9",
        env=only(bin_dir),
    )
    assert result.code == 0, str(result)
    values = _sets(_helm(project))
    assert (
        values["worker.keda.enabled"],
        values["worker.keda.minReplicaCount"],
        values["worker.keda.maxReplicaCount"],
    ) == ("true", "1", "9")


def test_deploy_fails_when_helm_does(project, bin_dir):
    fake(bin_dir, "helm")
    result = project.cli(*DEPLOY, env=only(bin_dir, FAKE_EXIT="1"))
    assert result.code == 1, str(result)
    assert "Deployment failed" in result.out


def test_deploy_without_oc_still_deploys(project, bin_dir):
    fake(bin_dir, "helm")
    result = project.cli(*DEPLOY, env=only(bin_dir))
    assert result.code == 0, str(result)
    assert "'oc' command not found" in result.out


def test_deploy_needs_a_registry(project, bin_dir):
    fake(bin_dir, "helm")
    env = only(bin_dir)
    (project.path / ".env").write_text("")
    result = project.cli("deploy", env=env)
    assert result.code == 1, str(result)
    assert "Registry is required" in result.out
    assert calls(project) == []


def test_deploy_needs_a_kafka_the_cluster_reaches(project, bin_dir):
    """The scaffolded .env used to say localhost:9092, which was deployed as it was."""
    fake(bin_dir, "helm")
    result = project.cli("deploy", "--registry", "r.local", env=only(bin_dir))
    assert result.code == 1 and "Kafka is required" in result.out, str(result)
    assert calls(project) == []


def test_build_reports_a_docker_failure_cleanly(project, bin_dir):
    """The exact build arguments are unit-tested against a mocked DockerClient
    (python_on_whales parses docker's output, which a fake cannot give); here: docker is
    reached, and its failure is a message and exit 1, not a traceback."""
    lock(project)
    fake(bin_dir, "docker")
    result = project.cli("build", "--registry", "r.local", env=only(bin_dir, FAKE_EXIT="1"))
    assert result.code == 1, str(result)
    assert "Failed to build/push reflowfy-api" in result.out
    assert "Traceback" not in result.text
    assert calls(project) and calls(project)[0][0] == "docker"
