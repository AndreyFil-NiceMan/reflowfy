"""`reflowfy deploy` with the project's own chart settings: deploy/values.yaml, --values, --set and
--dry-run. helm, kubectl and oc are stand-ins on PATH: there is no cluster here."""

import json
from pathlib import Path

import pytest

from tests.e2e.cli.test_cov_a_cli_commands import DEPLOY, _tools, flat

PLAIN = [*DEPLOY, "--no-kafka-sasl"]

RENDERED = """---
kind: Secret
data: {password: c2VjcmV0LWUyZQ==}
---
kind: Service
metadata: {name: reflowfy-api}
"""


@pytest.fixture
def work(tmp_path: Path) -> Path:
    path = tmp_path / "work"
    (path / "deploy").mkdir(parents=True)
    return path


def _env(tmp_path: Path, disk: str = "", helm: str = "") -> dict:
    """Tools that record helm's arguments, one per line, and answer with this disk."""
    return _tools(
        tmp_path,
        helm=f'printf "%s\\n" "$@" > {tmp_path}/called; {helm}',
        oc="exit 0",
        kubectl=f"echo '{disk}'",
    )


def _called(tmp_path: Path) -> list:
    return (tmp_path / "called").read_text().splitlines()


def test_the_values_file_beats_env_and_an_option_beats_both(project, tmp_path, work):
    (work / ".env").write_text(
        "WORKERS=1\nKEDA_ENABLED=false\nKAFKA_SECURITY_PROTOCOL=SASL_SSL\nENVIRONMENT=local\n"
    )
    (work / "deploy/values.yaml").write_text(
        "worker:\n  replicaCount: 3\n  keda: {pollingInterval: 30}\n"
        "api: {service: {type: NodePort}}\nauth: {existingSecret: tok}\n"
    )
    env = _env(tmp_path)

    done = project.cli(*PLAIN, cwd=work, env=env)
    assert done.code == 0, str(done)
    ran = _called(tmp_path)
    assert ran[ran.index("-f") + 1] == "deploy/values.yaml"
    assert not any(a.startswith(("worker.replicaCount=", "api.service.type=")) for a in ran), ran
    assert "kafka.sasl.securityProtocol=SASL_SSL" in ran, ran
    assert not any(a.startswith("observability.environment") for a in ran), ran
    assert "worker.replicaCount = 3 from deploy/values.yaml; .env (WORKERS) is not used" in flat(
        done
    ), str(done)
    assert "No API token" not in flat(done), str(done)

    typed = project.cli(
        *PLAIN, "--workers", "5", "--set", r"kafka.sasl.password=e2e\,pw", cwd=work, env=env
    )
    assert typed.code == 0 and "worker.replicaCount=5" in _called(tmp_path), str(typed)
    assert "e2e" not in " ".join(_called(tmp_path)) and "e2e" not in flat(typed), str(typed)


def test_dry_run_shows_everything_and_installs_nothing(project, tmp_path, work):
    (work / "deploy/prod.yaml").write_text("worker: {keda: {enabled: true}, tolerations: [a]}\n")
    env = _env(tmp_path, helm=f"cat <<'EOF'\n{RENDERED}EOF")
    dry = project.cli(
        *DEPLOY, "--kafka-password", "kpw-e2e", "--values", "deploy/prod.yaml", "--dry-run",
        cwd=work, env=env,
    )  # fmt: skip
    assert dry.code == 0, str(dry)
    assert _called(tmp_path)[:2] == ["template", "reflowfy"]
    shown = flat(dry)
    assert "worker.keda.enabled = true (deploy/prod.yaml)" in shown, shown
    assert f"worker.tolerations = {json.dumps(['a'])} (deploy/prod.yaml)" in shown, shown
    assert "kafka.sasl.password = *** (--kafka-password)" in shown, shown
    assert "kpw-e2e" not in shown and "c2VjcmV0" not in shown, shown
    assert "name: reflowfy-api" in shown and "nothing was changed" in shown, shown

    env = _env(tmp_path, helm="echo 'Error: bad chart' >&2; exit 1")
    broken = project.cli(*PLAIN, "--dry-run", cwd=work, env=env)
    assert broken.code == 1 and "Error: bad chart" in flat(broken), str(broken)


def test_the_disk_of_an_existing_database(project, tmp_path, work):
    size, storage = "postgresql.primary.persistence.size", "postgresql.primary.persistence"
    env = _env(tmp_path, disk="1Gi fast")
    kept = project.cli(*PLAIN, cwd=work, env=env)
    assert kept.code == 0, str(kept)
    assert {f"{size}=1Gi", f"{storage}.storageClass=fast"} <= set(_called(tmp_path)), str(kept)
    (tmp_path / "called").unlink()

    for asked, answer in (
        (f"{size}=500Mi", "cannot shrink to 500Mi"),
        (f"{size}=5Gi", "kubectl patch pvc data-reflowfy-postgresql-0"),
        (f"{size}=big", "is not a disk size"),
        (f"{storage}.storageClass=slow", "cannot move it to slow"),
    ):
        refused = project.cli(*PLAIN, "--set", asked, cwd=work, env=env)
        assert refused.code == 1 and answer in flat(refused), str(refused)
    assert not (tmp_path / "called").exists()  # helm was never run


def test_mistakes_stop_before_helm(project, tmp_path, work):
    env = _env(tmp_path)
    for text, answer in (
        ("worker: {\n", "Could not read the values file"),
        ("- a\n", "must hold settings such as"),
    ):
        (work / "deploy/values.yaml").write_text(text)
        bad = project.cli(*PLAIN, cwd=work, env=env)
        assert bad.code == 1 and answer in flat(bad), str(bad)
    (work / "deploy/values.yaml").write_text("# nothing yet\n")
    odd = project.cli(*PLAIN, "--set", "worker", cwd=work, env=env)
    assert odd.code == 1 and "--set takes key=value" in flat(odd), str(odd)
    assert not (tmp_path / "called").exists()


def test_init_writes_the_values_file(project, tmp_path):
    made = project.cli("init", "shop", "--no-lock", "--agent", "none", cwd=tmp_path)
    values = tmp_path / "shop/deploy/values.yaml"
    assert made.code == 0 and "pollingInterval" in values.read_text(), str(made)
    values.write_text("worker: {replicaCount: 2}\n")
    project.cli("init", "shop", "--no-lock", "--agent", "none", cwd=tmp_path)
    assert values.read_text() == "worker: {replicaCount: 2}\n"  # the user's file is kept

    values.unlink()
    values.parent.rmdir()
    values.parent.write_text("a file in the way")
    blocked = project.cli("init", "shop", "--no-lock", "--agent", "none", cwd=tmp_path)
    assert blocked.code == 0 and "Could not create deploy/values.yaml" in flat(blocked)
