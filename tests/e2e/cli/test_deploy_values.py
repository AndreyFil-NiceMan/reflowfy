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
kind: Deployment
metadata: {name: reflowfy-api}
env:
  - name: ORDERS_PASSWORD
    value: opw-e2e
  - usePasswordFiles: true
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
        *PLAIN, "--workers", "5", "--set", r"kafka.sasl.password=typed9\,pw", cwd=work, env=env
    )
    assert typed.code == 0 and "worker.replicaCount=5" in _called(tmp_path), str(typed)
    assert "typed9" not in " ".join(_called(tmp_path)) and "typed9" not in flat(typed), str(typed)


def test_dry_run_shows_everything_and_installs_nothing(project, tmp_path, work):
    (work / "deploy/prod.yaml").write_text(
        "worker: {keda: {enabled: true}, tolerations: [a]}\n"
        "api: {extra: [{name: MY_TOKEN, value: tok-e2e}]}\n"
    )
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
    for secret in ("kpw-e2e", "c2VjcmV0", "opw-e2e", "tok-e2e"):
        assert secret not in shown, shown
    assert "usePasswordFiles: true" in shown and "name: reflowfy-api" in shown, shown
    assert "nothing was changed" in shown, shown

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
        (f"{storage}.enabled=false", "cannot take it away"),
        ("postgresql.architecture=replication", "with an empty one"),
    ):
        refused = project.cli(*PLAIN, "--set", asked, cwd=work, env=env)
        assert refused.code == 1 and answer in flat(refused), str(refused)
    assert not (tmp_path / "called").exists()  # helm was never run

    # A blank in the file would give the chart's default.
    (work / "deploy/values.yaml").write_text(
        "postgresql: {primary: {persistence: {size: , storageClass: ''}}}\n"
    )
    env = _env(tmp_path, disk="1Gi")
    blank = project.cli(*PLAIN, cwd=work, env=env)
    assert blank.code == 0 and f"{size}=1Gi" in _called(tmp_path), str(blank)


def test_mistakes_stop_before_helm(project, tmp_path, work):
    env = _env(tmp_path)
    for text, answer in (
        ("worker: {\n", "Could not read the values file"),
        ("- a\n", "must hold settings such as"),
        ("a: \x01\n", "it is not valid YAML"),
        ("worker.replicaCount: 3\n", "worker: {replicaCount: ...}"),
        ("auth: {apiToken: 123}\n", "Put 'single quotes' around it"),
        ("worker:\n", "worker has no settings below it"),
        ("worker: {keda: {enabled: 'false'}}\n", "must be true or false, without quotes"),
        ("busybox: {image: {}}\nglobal: {security: 1}\n", "global.security has no settings"),
    ):
        (work / "deploy/values.yaml").write_text(text)
        bad = project.cli(*PLAIN, cwd=work, env=env)
        assert bad.code == 1 and answer in flat(bad), str(bad)
    (work / "deploy/values.yaml").write_text("# nothing yet\n")
    for option, answer in (
        ("worker", "--set takes key=value"),
        ("a[0].password=x", "put this list in a values file"),
        ("worker.keda=null", "name a setting below it"),
    ):
        odd = project.cli(*PLAIN, "--set", option, cwd=work, env=env)
        assert odd.code == 1 and answer in flat(odd), str(odd)
    both = project.cli(*PLAIN, "-f", "a.yaml,b.yaml", cwd=work, env=env)
    assert both.code == 1 and "give each file its own --values" in flat(both), str(both)
    url = {"DATABASE_URL": "postgresql://u:12#hunt@db:5432/d"}
    bad = project.cli(*PLAIN, "--no-deploy-postgres", cwd=work, env={**env, **url})
    assert bad.code == 1 and "Failed to parse DATABASE_URL" in flat(bad), str(bad)
    assert "hunt" not in flat(bad), str(bad)
    (work / "deploy/values.yaml").write_text("extraEnvFrom:\n")
    blank = project.cli(*PLAIN, "--env-from-secret", "pipes", cwd=work, env=env)
    assert blank.code == 1 and "extraEnvFrom has no settings" in flat(blank), str(blank)
    assert not (tmp_path / "called").exists()


def test_a_credential_and_the_secret_that_replaces_it(project, tmp_path, work):
    """The chart prefers an existing secret, so the weaker of the two is left out."""
    env = _env(tmp_path)
    (work / "deploy/values.yaml").write_text("auth: {existingSecret: tok}\n")
    (work / "deploy/b.yaml").write_text("auth: 1\n")
    (work / "deploy/c.yaml").write_text("auth: {existingSecret: other}\nworker: {}\n")
    files = ["-f", "deploy/b.yaml", "-f", "deploy/c.yaml"]
    done = project.cli(*PLAIN, *files, "--api-token", "t-e2e", cwd=work, env=env)
    assert done.code == 0 and "auth.existingSecret=" in _called(tmp_path), str(done)
    assert "t-e2e" not in " ".join(_called(tmp_path)), str(done)

    given = project.cli(*PLAIN, "--set", "auth.apiToken=x", cwd=work, env=env)
    assert given.code == 0 and "auth.existingSecret=" in _called(tmp_path), str(given)

    (work / "deploy/values.yaml").write_text("auth: {apiToken: file}\n")
    kept = project.cli(*PLAIN, cwd=work, env={**env, "REFLOWFY_API_TOKEN_SECRET": "envs"})
    assert kept.code == 0 and "envs" not in " ".join(_called(tmp_path)), str(kept)
    typed = project.cli(*PLAIN, "--api-token-secret", "mine", cwd=work, env=env)
    assert "auth.existingSecret=mine" in _called(tmp_path), str(typed)


def test_an_external_database_with_and_without_a_password(project, tmp_path, work):
    env = {**_env(tmp_path), "DATABASE_URL": "postgresql://u:pw-e2e@db/d"}
    (work / "deploy/values.yaml").write_text("worker: {replicaCount: 2}\n")
    (work / "deploy/b.yaml").write_text("worker: {}\n")
    asked = [*PLAIN, "--no-deploy-postgres", "-f", "deploy/b.yaml"]
    done = project.cli(*asked, cwd=work, env=env)
    assert done.code == 0 and "postgresql.external.host=db" in _called(tmp_path), str(done)
    assert not any(a.startswith("worker.replicaCount=") for a in _called(tmp_path)), str(done)
    assert "pw-e2e" not in " ".join(_called(tmp_path)) + flat(done), str(done)

    env["DATABASE_URL"] = "postgresql://u@db/d"
    without = project.cli(*asked, cwd=work, env=env)
    assert "postgresql.external.password=" in _called(tmp_path), str(without)


def test_the_database_route_follows_the_file(project, tmp_path, work):
    env = _env(tmp_path)
    (work / "deploy/values.yaml").write_text(
        "postgresql: {route: {enabled: true}, auth: {password: file}}\n"
    )
    done = project.cli(*PLAIN, cwd=work, env=env)
    assert done.code == 0 and "postgresql.tls.enabled=true" in _called(tmp_path), str(done)
    other = project.cli(*PLAIN, "--platform", "kubernetes", cwd=work, env=env)
    assert other.code == 1 and "creates an OpenShift Route" in flat(other), str(other)


def test_the_database_password_or_the_secret_that_holds_it(project, tmp_path, work):
    env = {**_env(tmp_path), "POSTGRES_PASSWORD": "env-e2e"}
    (work / "deploy/values.yaml").write_text(
        "postgresql: {route: {enabled: true}, auth: {existingSecret: pg}}\n"
    )
    done = project.cli(*PLAIN, "--dry-run", cwd=work, env=env)
    assert done.code == 0 and "postgresql.auth.existingSecret = pg" in flat(done), str(done)
    assert "postgresql.auth.password" not in flat(done), str(done)

    typed = project.cli(*PLAIN, "--postgres-password", "t-e2e", "--dry-run", cwd=work, env=env)
    assert typed.code == 0 and "postgresql.auth.existingSecret=" in _called(tmp_path), str(typed)
    assert "postgresql.auth.password = *** (--postgres-password)" in flat(typed), str(typed)

    (work / "deploy/values.yaml").write_text("postgresql: {route: {enabled: true}}\n")
    neither = project.cli(*PLAIN, cwd=work, env=_env(tmp_path))
    assert neither.code == 1 and "--pg-route requires" in flat(neither), str(neither)


def test_a_projects_variables_are_shown_without_their_credentials(project, tmp_path, work):
    (work / "deploy/values.yaml").write_text(
        "extraEnv:\n"
        "  - {name: ORDERS_DB, valueFrom: {secretKeyRef: {name: orders, key: url}}}\n"
        "  - {name: ORDERS_TOKEN, value: tok-e2e}\n"
        "worker: {nodeSelector: {disk.lab/type: ssd}}\n"
    )
    done = project.cli(*PLAIN, "--dry-run", cwd=work, env=_env(tmp_path))
    assert done.code == 0 and '"name": "ORDERS_DB"' in flat(done), str(done)
    assert "tok-e2e" not in flat(done) and "ssd (deploy/values.yaml)" in flat(done), str(done)


def test_run_history_and_the_pipelines_secret_in_the_file(project, tmp_path, work):
    (work / ".env").write_text(
        "ANALYTICS_ENABLED=true\nCLICKHOUSE_URL=http://envs:8123\nCLICKHOUSE_PASSWORD=ch-e2e\n"
        "ANALYTICS_RETENTION_DAYS=90\nORDERS_DB=x\nORDERS_KEY=x\n"
    )
    (work / "deploy/values.yaml").write_text(
        "clickhouse: {endpoint: 'http://files:8123', existingSecret: ch}\n"
        "telemetry: {enabled: true}\n"
        "extraEnv: [{name: ORDERS_DB, value: x}]\n"
        "worker: {extraEnvFrom: [{secretRef: {name: mine}}]}\n"
        "extraEnvFrom: [{secretRef: {name: shared}}]\n"
    )
    done = project.cli(*PLAIN, "--env-from-secret", "typed", cwd=work, env=_env(tmp_path))
    assert done.code == 0, str(done)
    ran, shown = _called(tmp_path), flat(done)
    assert "analytics.retentionDays=90" in ran, ran
    assert not any(a.startswith("clickhouse.endpoint=") for a in ran), ran
    assert "Run history: http://files:8123 as default (telemetry on)" in shown, shown
    # Added after the file's own Secret, whose place in the list it used to take.
    assert "extraEnvFrom[1].secretRef.name=typed" in ran, ran
    assert (
        "the Secret shared and the Secret mine and the Secret typed; it must hold ORDERS_KEY."
        in shown
    ), shown
    assert "ch-e2e" not in shown + " ".join(ran), shown

    # The file's own password: .env's is not sent beside it.
    (work / "deploy/values.yaml").write_text("clickhouse: {writerPassword: file-pw}\n")
    own = project.cli(*PLAIN, cwd=work, env=_env(tmp_path))
    assert own.code == 0 and "ch-e2e" not in flat(own) + " ".join(_called(tmp_path)), str(own)

    on = "analytics: {enabled: true}\n"
    for text, answer in (
        ("clickhouse: {endpoint: 'http://u:addr-e2e@ch'}\n", "holds a user or password"),
        ("clickhouse: {endpoint: 'http://u:addr-e2e\u2100@ch'}\n", "holds a user or password"),
        ("clickhouse: {endpoint: 'ch:8123'}\n", "must be http(s)://host"),
    ):
        (work / "deploy/values.yaml").write_text(on + text)
        refused = project.cli(*PLAIN, cwd=work, env=_env(tmp_path))
        assert refused.code == 1 and answer in flat(refused), str(refused)
        assert "addr-e2e" not in flat(refused), str(refused)
    (work / "deploy/values.yaml").write_text("analytics: {enabled: false}\n")
    named = "extraEnv[0].name=ORDERS_DB,extraEnvFrom[0].secretRef.name=given"
    off = project.cli(*PLAIN, "--set", named, cwd=work, env=_env(tmp_path))
    assert off.code == 0 and "Run history: off" in flat(off), str(off)
    assert not any(a.startswith(("analytics.", "clickhouse.")) for a in _called(tmp_path)), str(off)
    assert "the Secret given; it must hold ORDERS_KEY." in flat(off), str(off)


def test_a_deploy_from_a_folder_below_uses_the_same_settings(project, tmp_path, work):
    (work / ".env").write_text("REGISTRY=reg-e2e\nORDERS_URL=x\n")
    (work / ".env.pipelines").write_text("SHOP_URL=y\n")
    (work / "deploy/values.yaml").write_text("worker: {replicaCount: 3}\n")
    (work / "src").mkdir()

    done = project.cli(*PLAIN, cwd=work / "src", env=_env(tmp_path))

    assert done.code == 0, str(done)
    ran = _called(tmp_path)
    assert ran[ran.index("-f") + 1] == str(work / "deploy/values.yaml"), ran
    assert "Not sent to the cluster: SHOP_URL, ORDERS_URL." in flat(done), str(done)


def test_a_digest_goes_only_with_the_image_it_pins(project, tmp_path, work):
    (work / ".env").write_text("POSTGRES_IMAGE=mirror:5000/postgres:15@sha256:abc\n")
    env = _env(tmp_path)

    pinned = project.cli(*PLAIN, cwd=work, env=env)
    assert pinned.code == 0, str(pinned)
    assert "postgresql.image.digest=sha256:abc" in _called(tmp_path)
    assert "postgresql.image.repository=mirror:5000/postgres" in _called(tmp_path)

    other = project.cli(*PLAIN, "--set", "postgresql.image.tag=17", cwd=work, env=env)
    assert other.code == 0, str(other)
    assert "postgresql.image.digest=" in _called(tmp_path), _called(tmp_path)


def test_init_writes_the_values_file(project, tmp_path):
    made = project.cli("init", "shop", "--no-lock", "--agent", "none", cwd=tmp_path)
    values = tmp_path / "shop/deploy/values.yaml"
    assert made.code == 0 and "pollingInterval" in values.read_text(), str(made)
    assert "#extraEnv: []" in values.read_text(), str(made)
    values.write_text("worker: {replicaCount: 2}\n")
    project.cli("init", "shop", "--no-lock", "--agent", "none", cwd=tmp_path)
    assert values.read_text() == "worker: {replicaCount: 2}\n"  # the user's file is kept

    values.unlink()
    values.parent.rmdir()
    values.parent.write_text("a file in the way")
    blocked = project.cli("init", "shop", "--no-lock", "--agent", "none", cwd=tmp_path)
    assert blocked.code == 1 and "Could not make the project" in flat(blocked), str(blocked)
