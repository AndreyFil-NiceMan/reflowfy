"""`reflowfy deploy`: the helm/oc command lines it builds. Nothing is executed."""

import json
import os
import stat
import subprocess
from pathlib import Path
from typing import Any, Dict, List

import pytest
from typer.testing import CliRunner

import reflowfy
from reflowfy.cli.commands import deploy as deploy_mod
from reflowfy.cli import utils
from reflowfy.cli.deploy_values import CHART_VALUES
from reflowfy.cli.main import app
from reflowfy.cli.utils import console

# Built into URLs at runtime: a credentialed URL literal reads as a leaked secret
# to secret scanners (SonarCloud).
_DB_PW = "pw"

runner = CliRunner()

CHART = Path(reflowfy.__file__).parent / "helm/reflowfy"

# Every envvar the command reads; a developer's shell or .env must not leak in.
DEPLOY_ENV = [
    "REGISTRY",
    "PROJECT",
    "KAFKA_BOOTSTRAP_SERVERS",
    "KAFKA_SASL_ENABLED",
    "KAFKA_SASL_USERNAME",
    "KAFKA_SASL_PASSWORD",
    "KAFKA_SASL_EXISTING_SECRET",
    "BUSYBOX_IMAGE",
    "NAMESPACE",
    "IMAGE_PULL_SECRET",
    "DEPLOY_POSTGRES",
    "POSTGRES_IMAGE",
    "POSTGRES_ROUTE_ENABLED",
    "POSTGRES_PASSWORD",
    "KEDA_ENABLED",
    "KEDA_MIN_REPLICAS",
    "KEDA_MAX_REPLICAS",
    "KEDA_LAG_THRESHOLD",
    "KAFKA_TOPIC",
    "KAFKA_GROUP_ID",
    "WORKERS",
    "IMAGE_TAG",
    "LOG_DESTINATION",
    "ELASTIC_LOG_URL",
    "ELASTIC_LOG_USERNAME",
    "ELASTIC_LOG_PASSWORD",
    "DATABASE_URL",
    "REFLOWFY_API_TOKEN",
    "REFLOWFY_API_TOKEN_SECRET",
    "PIPELINE_ENV_SECRET",
    *CHART_VALUES,
    "DEPLOY_PLATFORM",
    "INGRESS_API_HOST",
    "INGRESS_MANAGER_HOST",
    "INGRESS_CLASS",
    "INGRESS_TLS_SECRET",
]


@pytest.fixture
def calls(monkeypatch, tmp_path) -> List[Dict[str, Any]]:
    """Record subprocess.run calls; chart path fixed; env and cwd isolated."""
    for name in DEPLOY_ENV:
        monkeypatch.delenv(name, raising=False)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(deploy_mod, "get_helm_chart_path", lambda: CHART)
    monkeypatch.setattr(console, "_width", 400)
    recorded: List[Dict[str, Any]] = []

    def fake_run(cmd: List[str], **kwargs: Any) -> subprocess.CompletedProcess:
        recorded.append({"cmd": list(cmd), **kwargs, **_values_file(cmd)})
        return subprocess.CompletedProcess(cmd, 0)

    monkeypatch.setattr(deploy_mod.subprocess, "run", fake_run)
    monkeypatch.delenv("HELM_KUBECONTEXT", raising=False)
    monkeypatch.setattr(deploy_mod, "ask_cluster", utils.ask_cluster)
    cluster_answers(monkeypatch)  # no database in the namespace yet
    return recorded


def cluster_answers(monkeypatch, stdout: str = "", code: int = 0, stderr: str = "") -> List[Any]:
    """What the cluster says when deploy asks for the database; returns the commands asked."""
    asked: List[Any] = []

    def answer(cmd: List[str], **kwargs: Any) -> subprocess.CompletedProcess:
        asked.append(cmd)
        return subprocess.CompletedProcess(cmd, code, stdout=stdout, stderr=stderr)

    monkeypatch.setattr(utils, "_run_quietly", answer)
    return asked


BASE = ["--registry", "reg.local", "--kafka", "k1:9092,k2:9092", "--kafka-password", "kpw"]


def _values_file(cmd: List[str]) -> Dict[str, Any]:
    """The secret values file helm is given (``-f``), read while helm "runs"."""
    path = cmd[-1]
    if cmd[0] != "helm" or cmd[-2:-1] != ["-f"] or "reflowfy-secrets-" not in path:
        return {}
    return {
        "values_path": path,
        "values": json.loads(Path(path).read_text()),
        "values_mode": stat.S_IMODE(os.stat(path).st_mode),
    }


def secrets(call: Dict[str, Any]) -> Dict[str, str]:
    """The secret values file as flat ``a.b.c -> value`` pairs ({} when there was none)."""
    flat: Dict[str, str] = {}

    def walk(node: Dict[str, Any], prefix: str) -> None:
        for key, value in node.items():
            if isinstance(value, dict):
                walk(value, f"{prefix}{key}.")
            else:
                flat[f"{prefix}{key}"] = value

    walk(call.get("values", {}), "")
    return flat


def deploy(*args: str) -> Any:
    return runner.invoke(app, ["deploy", *args])


def sets(cmd: List[str]) -> List[str]:
    """The values passed with --set, in order."""
    return [cmd[i + 1] for i, arg in enumerate(cmd) if arg == "--set"]


def set_map(cmd: List[str]) -> Dict[str, str]:
    return dict(s.split("=", 1) for s in sets(cmd))


class TestValidation:
    def test_registry_required(self, calls):
        result = deploy("--kafka", "k:9092", "--no-kafka-sasl")
        assert result.exit_code == 1
        assert "Registry is required" in result.output
        assert "No .env file found" in result.output
        assert calls == []

    def test_kafka_required(self, calls):
        result = deploy("--registry", "reg.local")
        assert result.exit_code == 1
        assert "Kafka is required" in result.output
        assert calls == []

    def test_sasl_needs_a_password_or_secret(self, calls):
        result = deploy("--registry", "reg.local", "--kafka", "k:9092")
        assert result.exit_code == 1
        assert "Kafka SASL is enabled but no password was provided" in result.output
        assert calls == []

    def test_pg_route_needs_a_password(self, calls):
        result = deploy(*BASE, "--pg-route")
        assert result.exit_code == 1
        assert "--pg-route requires --postgres-password" in result.output
        assert calls == []

    def test_external_db_needs_database_url(self, calls):
        result = deploy(*BASE, "--no-deploy-postgres")
        assert result.exit_code == 1
        assert "DATABASE_URL is required" in result.output
        assert calls == []

    def test_missing_chart(self, calls, monkeypatch):
        def missing() -> Path:
            raise FileNotFoundError("Helm chart not found.")

        monkeypatch.setattr(deploy_mod, "get_helm_chart_path", missing)
        result = deploy(*BASE)
        assert result.exit_code == 1
        assert "Helm chart not found." in result.output
        assert calls == []


class TestHelmCommand:
    def test_defaults(self, calls):
        result = deploy(*BASE)
        assert result.exit_code == 0, result.output

        helm, expose_api, expose_manager = calls
        cmd = helm["cmd"]
        assert cmd[:5] == ["helm", "upgrade", "--install", "reflowfy", str(CHART)]
        assert cmd[5:7] == ["--namespace", "reflowfy"]
        assert helm["check"] is True

        values = set_map(cmd)
        version = reflowfy.__version__
        for component in ("api", "reflow-manager", "worker"):
            key = {"api": "api", "reflow-manager": "reflowManager", "worker": "worker"}[component]
            assert values[f"{key}.image.repository"] == f"reg.local/reflowfy/reflowfy-{component}"
            assert values[f"{key}.image.tag"] == version
            assert values[f"{key}.image.pullPolicy"] == "Always"
        assert values["kafka.external.bootstrapServers"] == "k1:9092\\,k2:9092"
        assert values["kafka.topic"] == "reflow.jobs"
        assert values["kafka.groupId"] == "reflowfy-workers"
        assert values["kafka.sasl.enabled"] == "true"
        assert "kafka.sasl.password" not in values  # not on the command line
        assert secrets(helm) == {"kafka.sasl.password": "kpw"}
        assert cmd[-2:] == ["-f", helm["values_path"]]
        assert values["busybox.image"] == "busybox:1.36"
        assert values["postgresql.enabled"] == "true"
        assert values["worker.keda.enabled"] == "false"
        assert values["worker.replicaCount"] == "1"
        assert "deployTimestamp" in values
        assert "global.imagePullSecrets[0].name" not in values
        assert not any(k.startswith("observability.") for k in values)

        assert expose_api["cmd"] == [
            "oc",
            "expose",
            "svc/reflowfy-api",
            "--name=reflowfy-api",
            "-n",
            "reflowfy",
        ]
        assert expose_manager["cmd"][:3] == ["oc", "expose", "svc/reflowfy-reflow-manager"]
        assert "Deployment Complete" in result.output

    def test_namespace_project_tag_and_pull_secret(self, calls):
        result = deploy(
            *BASE,
            "--namespace",
            "team-a",
            "--project",
            "proj",
            "--tag",
            "1.2.3",
            "--image-pull-secret",
            "pull",
        )
        assert result.exit_code == 0, result.output
        cmd = calls[0]["cmd"]
        assert cmd[5:7] == ["--namespace", "team-a"]
        values = set_map(cmd)
        assert values["api.image.repository"] == "reg.local/proj/reflowfy-api"
        assert values["worker.image.tag"] == "1.2.3"
        assert values["global.imagePullSecrets[0].name"] == "pull"
        assert calls[1]["cmd"][-2:] == ["-n", "team-a"]

    def test_project_defaults_to_namespace(self, calls):
        result = deploy(*BASE, "--namespace", "team-b")
        assert result.exit_code == 0, result.output
        assert set_map(calls[0]["cmd"])["api.image.repository"] == "reg.local/team-b/reflowfy-api"

    def test_existing_secret_wins_over_password(self, calls):
        result = deploy(
            "--registry",
            "reg.local",
            "--kafka",
            "k:9092",
            "--kafka-username",
            "svc",
            "--kafka-existing-secret",
            "kafka-creds",
        )
        assert result.exit_code == 0, result.output
        values = set_map(calls[0]["cmd"])
        assert values["kafka.sasl.username"] == "svc"
        # The secret's *name* is no credential: it stays a --set argument.
        assert values["kafka.sasl.existingSecret"] == "kafka-creds"
        assert secrets(calls[0]) == {}
        assert "kafka.sasl.password" not in values

    def test_no_sasl(self, calls):
        result = deploy("--registry", "reg.local", "--kafka", "k:9092", "--no-kafka-sasl")
        assert result.exit_code == 0, result.output
        values = set_map(calls[0]["cmd"])
        assert values["kafka.sasl.enabled"] == "false"
        assert not any(k.startswith("kafka.sasl.") and k != "kafka.sasl.enabled" for k in values)

    @pytest.mark.parametrize(
        "image, repo, tag",
        [
            ("myrepo/postgres:14", "myrepo/postgres", "14"),
            ("myrepo/postgres", "myrepo/postgres", "latest"),
            ("registry.lab:5000/postgres", "registry.lab:5000/postgres", "latest"),
            ("registry.lab:5000/postgres:14", "registry.lab:5000/postgres", "14"),
        ],
    )
    def test_custom_postgres_image(self, calls, image, repo, tag):
        result = deploy(*BASE, "--postgres-image", image)
        assert result.exit_code == 0, result.output
        values = set_map(calls[0]["cmd"])
        assert values["postgresql.image.repository"] == repo
        assert values["postgresql.image.tag"] == tag
        assert values["postgresql.image.registry"] == ""
        assert values["global.security.allowInsecureImages"] == "true"
        assert values["postgresql.image.digest"] == ""
        # copy-certs init container (only with TLS) reuses the same image: air-gap
        assert values["postgresql.volumePermissions.image.repository"] == repo
        assert values["postgresql.volumePermissions.image.tag"] == tag
        assert values["postgresql.volumePermissions.image.registry"] == ""

    @pytest.mark.parametrize(
        "image, repo, tag",
        [
            ("postgres@sha256:abc", "postgres", "latest"),
            ("registry.lab:5000/postgres:14@sha256:abc", "registry.lab:5000/postgres", "14"),
        ],
    )
    def test_a_postgres_image_with_a_digest(self, calls, image, repo, tag):
        result = deploy(*BASE, "--postgres-image", image)
        assert result.exit_code == 0, result.output
        values = set_map(calls[0]["cmd"])
        for key in ("postgresql.image", "postgresql.volumePermissions.image"):
            shown = [values[f"{key}.{part}"] for part in ("repository", "tag", "digest")]
            assert shown == [repo, tag, "sha256:abc"]

    @pytest.mark.parametrize("stronger", ["file", "--set", "--set of another repository"])
    def test_a_digest_goes_only_with_the_image_it_pins(self, calls, monkeypatch, stronger):
        """The chart prefers a digest to the tag: .env's digest undid the tag that beats .env."""
        monkeypatch.setenv("POSTGRES_IMAGE", "mirror.lab:5000/postgres:15@sha256:abc")
        extra = []
        if stronger == "file":
            Path("deploy").mkdir()
            Path("deploy/values.yaml").write_text("postgresql: {image: {tag: 17}}")
        elif stronger == "--set":
            extra = ["--set", "postgresql.image.tag=17"]
        else:
            extra = ["--set", "postgresql.image.repository=other/postgres"]

        result = deploy(*BASE, *extra)

        assert result.exit_code == 0, result.output
        values = set_map(calls[0]["cmd"])
        assert values["postgresql.image.digest"] == ""
        assert values["postgresql.volumePermissions.image.digest"] == "sha256:abc"

    def test_postgres_password_and_route(self, calls):
        result = deploy(*BASE, "--postgres-password", "pgpw", "--pg-route")
        assert result.exit_code == 0, result.output
        values = set_map(calls[0]["cmd"])
        assert secrets(calls[0])["postgresql.auth.password"] == "pgpw"
        assert secrets(calls[0])["postgresql.auth.postgresPassword"] == "pgpw"
        assert "postgresql.auth.password" not in values
        assert values["postgresql.route.enabled"] == "true"
        assert values["postgresql.tls.enabled"] == "true"

    def test_no_route_leaves_tls_at_chart_default(self, calls):
        # TLS (and with it the Postgres copy-certs init container) stays off
        # unless the Route needs it.
        result = deploy(*BASE)
        assert result.exit_code == 0, result.output
        assert "postgresql.tls.enabled" not in set_map(calls[0]["cmd"])

    def test_external_database(self, calls, monkeypatch):
        monkeypatch.setenv("DATABASE_URL", f"postgresql://user:{_DB_PW}@db.example:6543/reflow")
        result = deploy(*BASE, "--no-deploy-postgres")
        assert result.exit_code == 0, result.output
        values = set_map(calls[0]["cmd"])
        assert values["postgresql.enabled"] == "false"
        assert values["postgresql.external.host"] == "db.example"
        assert values["postgresql.external.port"] == "6543"
        assert values["postgresql.external.database"] == "reflow"
        assert values["postgresql.external.username"] == "user"
        assert secrets(calls[0])["postgresql.external.password"] == _DB_PW
        assert "postgresql.external.password" not in values

    def test_the_options_of_an_external_database_url_are_kept(self, calls, monkeypatch):
        """sslmode=verify-full was dropped: the pods connected without checking the server."""
        options = "sslmode=verify-full&sslrootcert=/ca/ca.crt"
        monkeypatch.setenv("DATABASE_URL", f"postgresql://user:{_DB_PW}@db.example/r?{options}")
        result = deploy(*BASE, "--no-deploy-postgres")
        assert result.exit_code == 0, result.output
        assert set_map(calls[0]["cmd"])["postgresql.external.options"] == options
        helpers = (CHART / "templates/_helpers.tpl").read_text()
        assert "?{{ .Values.postgresql.external.options }}" in helpers

    @pytest.mark.parametrize("name", ["password", "sslpassword", "sslmode=require&PASSWORD"])
    def test_a_password_among_the_options_is_refused(self, calls, monkeypatch, name):
        monkeypatch.setenv("DATABASE_URL", f"postgresql://user@db.example/r?{name}={_DB_PW}")
        result = deploy(*BASE, "--no-deploy-postgres")
        assert result.exit_code == 1 and "password after the ?" in result.output
        assert _DB_PW not in result.output and calls == []

    def test_a_kafka_with_tls_and_no_login_gets_its_protocol(self):
        """The protocol was written only beside the SASL user: the pods connected in plain
        text."""
        helpers = (CHART / "templates/_helpers.tpl").read_text()
        assert '{{- define "reflowfy.kafka.tlsOnly" -}}' in helpers
        assert 'with include "reflowfy.kafka.securityEnv" .' in helpers
        for service in ("worker", "reflow-manager"):
            template = (CHART / f"templates/{service}.yaml").read_text()
            assert 'include "reflowfy.kafka.env" .' in template
        worker = (CHART / "templates/worker.yaml").read_text()
        assert 'else if include "reflowfy.kafka.tlsOnly" .' in worker

    def test_external_database_default_port(self, calls, monkeypatch):
        monkeypatch.setenv("DATABASE_URL", "postgresql://user@db.example/reflow")
        result = deploy(*BASE, "--no-deploy-postgres")
        assert result.exit_code == 0, result.output
        values = set_map(calls[0]["cmd"])
        assert values["postgresql.external.port"] == "5432"
        assert values["postgresql.external.password"] == ""

    def test_keda(self, calls):
        result = deploy(
            *BASE,
            "--keda",
            "--keda-min",
            "2",
            "--keda-max",
            "20",
            "--keda-lag-threshold",
            "50",
        )
        assert result.exit_code == 0, result.output
        values = set_map(calls[0]["cmd"])
        assert values["worker.keda.enabled"] == "true"
        assert values["worker.keda.minReplicaCount"] == "2"
        assert values["worker.keda.maxReplicaCount"] == "20"
        assert values["worker.keda.lagThreshold"] == "50"
        assert "worker.replicaCount" not in values

    def test_workers_topic_group_and_observability(self, calls):
        result = deploy(
            *BASE,
            "--workers",
            "4",
            "--kafka-topic",
            "t",
            "--kafka-group-id",
            "g",
            "--log-destination",
            "both",
            "--elastic-log-url",
            "https://es:9200",
            "--elastic-log-username",
            "elastic",
            "--elastic-log-password",
            "espw",
        )
        assert result.exit_code == 0, result.output
        values = set_map(calls[0]["cmd"])
        assert values["worker.replicaCount"] == "4"
        assert values["kafka.topic"] == "t"
        assert values["kafka.groupId"] == "g"
        assert values["observability.logDestination"] == "both"
        assert values["observability.elasticLog.url"] == "https://es:9200"
        assert values["observability.elasticLog.username"] == "elastic"
        assert secrets(calls[0])["observability.elasticLog.password"] == "espw"
        assert "observability.elasticLog.password" not in values

    def test_reads_options_from_environment(self, calls, monkeypatch):
        monkeypatch.setenv("REGISTRY", "env.reg")
        monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "envk:9092")
        monkeypatch.setenv("KAFKA_SASL_ENABLED", "false")
        monkeypatch.setenv("NAMESPACE", "env-ns")
        monkeypatch.setenv("IMAGE_TAG", "9.9.9")
        result = deploy()
        assert result.exit_code == 0, result.output
        cmd = calls[0]["cmd"]
        assert cmd[5:7] == ["--namespace", "env-ns"]
        values = set_map(cmd)
        assert values["api.image.repository"] == "env.reg/env-ns/reflowfy-api"
        assert values["api.image.tag"] == "9.9.9"
        assert values["kafka.external.bootstrapServers"] == "envk:9092"


class TestExecution:
    def test_helm_failure_stops_before_routes(self, calls, monkeypatch):
        def failing_run(cmd: List[str], **kwargs: Any) -> None:
            calls.append({"cmd": list(cmd), **kwargs})
            raise subprocess.CalledProcessError(1, cmd)

        monkeypatch.setattr(deploy_mod.subprocess, "run", failing_run)
        result = deploy(*BASE)
        assert result.exit_code == 1
        assert "Deployment failed" in result.output
        assert [c["cmd"][0] for c in calls] == ["helm"]

    def test_missing_oc_is_a_warning(self, calls, monkeypatch):
        def run(cmd: List[str], **kwargs: Any) -> subprocess.CompletedProcess:
            calls.append({"cmd": list(cmd), **kwargs})
            if cmd[0] == "oc":
                raise FileNotFoundError("oc")
            return subprocess.CompletedProcess(cmd, 0)

        monkeypatch.setattr(deploy_mod.subprocess, "run", run)
        result = deploy(*BASE)
        assert result.exit_code == 0, result.output
        assert "'oc' command not found. Skipping route creation." in result.output
        assert "Deployment Complete" in result.output

    def test_route_output_is_silenced(self, calls):
        deploy(*BASE)
        for call in calls[1:]:
            assert call["stdout"] is subprocess.DEVNULL
            assert call["stderr"] is subprocess.PIPE  # read, to tell AlreadyExists apart

    def test_an_existing_route_is_fine(self, calls, monkeypatch):
        def run(cmd: List[str], **kwargs: Any) -> subprocess.CompletedProcess:
            calls.append({"cmd": list(cmd), **kwargs})
            if cmd[0] == "oc":
                return subprocess.CompletedProcess(cmd, 1, stderr='routes "x" AlreadyExists')
            return subprocess.CompletedProcess(cmd, 0)

        monkeypatch.setattr(deploy_mod.subprocess, "run", run)
        result = deploy(*BASE)
        assert "Routes created/verified" in result.output

    def test_a_failed_route_is_reported_not_claimed(self, calls, monkeypatch):
        """It used to print 'Routes created/verified' whatever oc said."""

        def run(cmd: List[str], **kwargs: Any) -> subprocess.CompletedProcess:
            calls.append({"cmd": list(cmd), **kwargs})
            if cmd[0] == "oc":
                return subprocess.CompletedProcess(cmd, 1, stderr="Forbidden: no access")
            return subprocess.CompletedProcess(cmd, 0)

        monkeypatch.setattr(deploy_mod.subprocess, "run", run)
        result = deploy(*BASE)
        assert "Routes created/verified" not in result.output
        assert "Could not create route reflowfy-api: Forbidden: no access" in result.output

    def test_helm_command_is_printed(self, calls):
        result = deploy(*BASE)
        assert "Helm Command:" in result.output
        assert "helm" in result.output and "upgrade" in result.output

    def test_printed_helm_command_masks_secrets(self, calls):
        result = deploy(
            *BASE,
            "--postgres-password",
            "pg-s3cret",
            "--elastic-log-password",
            "es-s3cret",
        )
        assert result.exit_code == 0, result.output
        # helm gets them in a values file; neither the echo nor the argv holds them.
        assert secrets(calls[0])["postgresql.auth.password"] == "pg-s3cret"
        for secret in ("kpw", "pg-s3cret", "es-s3cret"):
            assert secret not in result.output
            assert not any(secret in arg for arg in calls[0]["cmd"])
        assert "-f <secret values file>" in " ".join(result.output.replace("\\", " ").split())


class TestSecretValuesFile:
    def test_helm_reads_the_secrets_from_a_private_file_removed_afterwards(self, calls):
        result = deploy(*BASE, "--postgres-password", "pg-pw")
        assert result.exit_code == 0, result.output

        helm = calls[0]
        assert helm["values"] == {
            "kafka": {"sasl": {"password": "kpw"}},
            "postgresql": {"auth": {"password": "pg-pw", "postgresPassword": "pg-pw"}},
        }
        assert helm["values_mode"] == 0o600
        assert helm["cmd"][-2:] == ["-f", helm["values_path"]]
        assert not os.path.exists(helm["values_path"])  # deleted once helm returned
        for secret in ("kpw", "pg-pw"):
            assert not any(secret in arg for arg in helm["cmd"])

    def test_the_file_is_removed_when_helm_fails(self, calls, monkeypatch):
        def failing_run(cmd: List[str], **kwargs: Any) -> None:
            calls.append({"cmd": list(cmd), **kwargs, **_values_file(cmd)})
            raise subprocess.CalledProcessError(1, cmd)

        monkeypatch.setattr(deploy_mod.subprocess, "run", failing_run)
        result = deploy(*BASE)
        assert result.exit_code == 1
        assert calls[0]["values"] == {"kafka": {"sasl": {"password": "kpw"}}}
        assert not os.path.exists(calls[0]["values_path"])

    def test_the_shown_command_names_the_file_not_the_password(self, calls):
        result = deploy(*BASE)
        shown = " ".join(result.output.replace("\\", " ").split())
        assert "-f <secret values file>" in shown
        assert "kpw" not in shown and "kafka.sasl.password" not in shown

    def test_no_secrets_no_file(self, calls):
        result = deploy("--registry", "reg.local", "--kafka", "k:9092", "--no-kafka-sasl")
        assert result.exit_code == 0, result.output
        assert "-f" not in calls[0]["cmd"]
        assert "values" not in calls[0]
        assert "<secret values file>" not in result.output


class TestApiToken:
    """The token was not a deploy option: a token set on the release by hand was reset
    by the next deploy, which also exposed the manager's Route with no word."""

    def test_the_token_from_the_env_goes_in_the_secret_values_file(self, calls, monkeypatch):
        monkeypatch.setenv("REFLOWFY_API_TOKEN", " t0ken-from-env ")
        result = deploy(*BASE)
        assert result.exit_code == 0, result.output
        helm = calls[0]
        assert secrets(helm)["auth.apiToken"] == "t0ken-from-env"
        assert "t0ken-from-env" not in " ".join(helm["cmd"]) + result.output
        assert "No API token" not in result.output

    def test_an_existing_secret_is_named_instead(self, calls):
        result = deploy(*BASE, "--api-token-secret", "my-token", "--api-token", "ignored")
        assert result.exit_code == 0, result.output
        assert set_map(calls[0]["cmd"])["auth.existingSecret"] == "my-token"
        assert "auth.apiToken" not in secrets(calls[0])

    @pytest.mark.parametrize("token", [None, "  "])
    def test_no_token_is_a_warning_naming_the_open_routes(self, calls, token):
        args = [*BASE, *(["--api-token", token] if token is not None else [])]
        result = deploy(*args)
        assert result.exit_code == 0, result.output
        assert "No API token" in result.output and "OpenShift Routes" in " ".join(
            result.output.split()
        )
        assert "auth.apiToken" not in secrets(calls[0])


KUBERNETES = [*BASE, "--platform", "kubernetes"]


class TestKubernetesPlatform:
    """`--platform kubernetes` (Rancher): no `oc`, an Ingress instead of Routes."""

    def test_runs_helm_only(self, calls):
        result = deploy(*KUBERNETES)
        assert result.exit_code == 0, result.output
        assert [c["cmd"][0] for c in calls] == ["helm"]
        values = set_map(calls[0]["cmd"])
        # Without an fsGroup PostgreSQL cannot write to its volume outside OpenShift.
        assert values["postgresql.primary.podSecurityContext.enabled"] == "true"
        assert not any(k.startswith("ingress.") for k in values)

    def test_openshift_stays_the_default(self, calls):
        result = deploy(*BASE)
        assert result.exit_code == 0, result.output
        assert [c["cmd"][0] for c in calls] == ["helm", "oc", "oc"]
        values = set_map(calls[0]["cmd"])
        assert "postgresql.primary.podSecurityContext.enabled" not in values
        assert not any(k.startswith("ingress.") for k in values)
        assert "oc get routes -n reflowfy" in result.output

    def test_ingress_options_reach_the_chart(self, calls):
        result = deploy(
            *KUBERNETES,
            "--api-host",
            "api.lab",
            "--manager-host",
            "manager.lab",
            "--ingress-class",
            "nginx",
            "--ingress-tls-secret",
            "lab-tls",
        )
        assert result.exit_code == 0, result.output
        values = set_map(calls[0]["cmd"])
        assert {k: v for k, v in values.items() if k.startswith("ingress.")} == {
            "ingress.apiHost": "api.lab",
            "ingress.managerHost": "manager.lab",
            "ingress.className": "nginx",
            "ingress.tlsSecret": "lab-tls",
        }
        assert "this deploy exposes api.lab and manager.lab" in result.output
        # A secret's name is no credential: the printed command can be run as it is.
        assert "ingress.tlsSecret=lab-tls" in result.output

    @pytest.mark.parametrize("tls, scheme", [((), "http"), (("lab-tls",), "https")])
    def test_next_steps_give_the_addresses_to_open(self, calls, tls, scheme):
        options = [arg for name in tls for arg in ("--ingress-tls-secret", name)]
        hosts = ["--api-host", "api.lab", "--manager-host", "manager.lab"]
        result = deploy(*KUBERNETES, *hosts, *options)
        assert result.exit_code == 0, result.output
        assert f"API:     {scheme}://api.lab" in result.output
        assert f"Manager: {scheme}://manager.lab" in result.output

    def test_settings_come_from_the_environment(self, calls, monkeypatch):
        monkeypatch.setenv("DEPLOY_PLATFORM", "kubernetes")
        monkeypatch.setenv("INGRESS_API_HOST", "api.lab")
        monkeypatch.setenv("INGRESS_MANAGER_HOST", "")  # as `reflowfy init` writes it
        result = deploy(*BASE)
        assert result.exit_code == 0, result.output
        assert [c["cmd"][0] for c in calls] == ["helm"]
        values = set_map(calls[0]["cmd"])
        assert values["ingress.apiHost"] == "api.lab"
        assert "ingress.managerHost" not in values

    def test_next_steps_use_kubectl(self, calls):
        result = deploy(*KUBERNETES, "--namespace", "team", "--api-host", "api.lab")
        assert result.exit_code == 0, result.output
        assert "kubectl get pods -n team" in result.output
        assert "kubectl get ingress -n team" in result.output
        assert "API:     http://api.lab" in result.output
        assert "kubectl port-forward -n team svc/reflowfy-reflow-manager 8001:8001" in result.output
        assert "oc get" not in result.output

    def test_without_hosts_the_services_are_reached_by_port_forward(self, calls):
        result = deploy(*KUBERNETES)
        assert "kubectl port-forward -n reflowfy svc/reflowfy-api 8000:8000" in result.output
        assert "kubectl get ingress" not in result.output
        assert "is reachable by every pod in the cluster" in result.output

    def test_pg_route_is_refused(self, calls):
        result = deploy(*KUBERNETES, "--pg-route", "--postgres-password", "pw")
        assert result.exit_code == 1
        assert "svc/reflowfy-postgresql 5432:5432" in result.output
        assert calls == []

    def test_an_external_database_needs_no_postgres_settings(self, calls, monkeypatch):
        monkeypatch.setenv("DATABASE_URL", "postgresql://user@db.example/reflow")
        monkeypatch.setenv("POSTGRES_ROUTE_ENABLED", "true")  # no PostgreSQL to expose
        result = deploy(*KUBERNETES, "--no-deploy-postgres")
        assert result.exit_code == 0, result.output
        assert set_map(calls[0]["cmd"])["postgresql.enabled"] == "false"

    @pytest.mark.parametrize("option", ["--ingress-class", "--ingress-tls-secret"])
    def test_an_ingress_needs_a_host(self, calls, option):
        result = deploy(*KUBERNETES, option, "x")
        assert result.exit_code == 1
        assert "An Ingress needs a host" in result.output
        assert calls == []

    @pytest.mark.parametrize(
        "option", ["--api-host", "--manager-host", "--ingress-class", "--ingress-tls-secret"]
    )
    def test_ingress_options_are_refused_on_openshift(self, calls, option):
        result = deploy(*BASE, option, "x.lab")
        assert result.exit_code == 1
        assert "add --platform kubernetes" in result.output
        assert calls == []

    def test_an_unknown_platform_is_refused(self, calls):
        result = deploy(*BASE, "--platform", "nomad")
        assert result.exit_code == 2
        assert calls == []


class TestExistingDatabase:
    """The disk size of an existing database cannot change in an upgrade: Kubernetes refuses it,
    after the other deployments have already changed."""

    SIZE = "postgresql.primary.persistence.size"

    def test_its_disk_size_is_kept(self, calls, monkeypatch):
        asked = cluster_answers(monkeypatch, stdout="1Gi ")
        result = deploy(*BASE, "--namespace", "team")
        assert result.exit_code == 0, result.output
        assert set_map(calls[0]["cmd"])[self.SIZE] == "1Gi"
        assert "storageClass" not in " ".join(calls[0]["cmd"])
        assert "Keeping the database's 1Gi disk" in result.output
        (cmd,) = asked
        assert cmd[:4] == ["kubectl", "get", "statefulset", "reflowfy-postgresql"]
        assert cmd[cmd.index("-n") + 1] == "team" and "--context" not in cmd

    def test_a_new_database_gets_the_charts_default(self, calls):
        result = deploy(*BASE)
        assert result.exit_code == 0 and self.SIZE not in set_map(calls[0]["cmd"])
        assert "Keeping" not in result.output

    def test_the_cluster_helm_changes_is_asked(self, calls, monkeypatch):
        asked = cluster_answers(monkeypatch, stdout="1Gi ")
        monkeypatch.setenv("HELM_KUBECONTEXT", "prod")
        assert deploy(*BASE).exit_code == 0
        assert asked[0][-2:] == ["--context", "prod"]

    def test_an_external_database_is_not_looked_for(self, calls, monkeypatch):
        asked = cluster_answers(monkeypatch, stdout="1Gi ")
        monkeypatch.setenv("DATABASE_URL", "postgresql://u@db/reflow")
        assert deploy(*BASE, "--no-deploy-postgres").exit_code == 0
        assert asked == [] and self.SIZE not in set_map(calls[0]["cmd"])

    @pytest.mark.parametrize(
        "answer, reason",
        [
            ({"code": 1, "stderr": "warning\nError: forbidden [x]"}, "(Error: forbidden [x])"),
            ({"code": 7}, "(kubectl failed (exit 7))"),
            ({"stdout": "10Gi,postgresql.enabled=false"}, "(unexpected answer: 10Gi,"),
        ],
    )
    def test_when_it_cannot_be_read_the_deploy_goes_on_with_a_warning(
        self, calls, monkeypatch, answer, reason
    ):
        cluster_answers(monkeypatch, **answer)
        result = deploy(*BASE)
        assert result.exit_code == 0 and self.SIZE not in set_map(calls[0]["cmd"])
        assert "Could not check for an existing database" in result.output
        assert reason in result.output

    def test_without_kubectl_oc_is_asked(self, calls, monkeypatch):
        asked = cluster_answers(monkeypatch, stdout="1Gi ")
        monkeypatch.setattr(utils, "_which", lambda name: None if name == "kubectl" else name)
        assert deploy(*BASE).exit_code == 0
        assert asked[0][0] == "oc"

    def test_no_client_or_one_that_hangs(self, calls, monkeypatch):
        def hangs(cmd: List[str], **kwargs: Any) -> None:
            raise subprocess.TimeoutExpired(cmd, kwargs["timeout"])

        monkeypatch.setattr(utils, "_run_quietly", hangs)
        assert "kubectl: TimeoutExpired" in deploy(*BASE).output
        monkeypatch.setattr(utils, "_which", lambda name: name if name == "helm" else None)
        result = deploy(*BASE)
        assert result.exit_code == 0 and "neither kubectl nor oc was found" in result.output
