"""`reflowfy deploy`: who wins between .env, deploy/values.yaml, options and --set."""

import subprocess
from pathlib import Path
from typing import Any, Dict

import pytest
import yaml

import reflowfy.cli.helm_values as helm_values
from reflowfy.cli.commands import deploy as deploy_mod
import test_cli_deploy_unit as harness
from test_cli_deploy_unit import BASE, cluster_answers, deploy, secrets, set_map, sets

calls = harness.calls  # the fixture

NO_SASL = ["--registry", "reg.local", "--kafka", "k:9092", "--no-kafka-sasl"]


@pytest.fixture(autouse=True)
def _no_developer_settings(monkeypatch):
    for name in helm_values.ENV_SETTINGS:
        monkeypatch.delenv(name, raising=False)


def write(text: str, path: str = "deploy/values.yaml") -> str:
    Path(path).parent.mkdir(exist_ok=True)
    Path(path).write_text(text)
    return path


def flat(result: Any) -> str:
    return " ".join(result.output.split())


class TestPrecedence:
    def test_the_projects_file_beats_env(self, calls, monkeypatch):
        write("worker: {replicaCount: 3}\nkafka: {topic: mine}\n")
        monkeypatch.setenv("WORKERS", "1")
        monkeypatch.setenv("KAFKA_GROUP_ID", "from-env")
        result = deploy(*NO_SASL)
        assert result.exit_code == 0, result.output
        cmd = calls[0]["cmd"]
        assert cmd[cmd.index("-f") + 1] == "deploy/values.yaml"
        values = set_map(cmd)
        # helm ranks --set above any file, so the weaker value must not be sent at all
        assert "worker.replicaCount" not in values and "kafka.topic" not in values
        assert values["kafka.groupId"] == "from-env"
        assert (
            "worker.replicaCount = 3 from deploy/values.yaml; .env (WORKERS) is not used"
            in flat(result)
        )
        assert "kafka.topic = " not in flat(result)  # only deploy's own default was replaced

    def test_a_typed_option_beats_the_file(self, calls):
        write("worker: {replicaCount: 3}\n")
        result = deploy(*NO_SASL, "--workers", "5")
        assert set_map(calls[0]["cmd"])["worker.replicaCount"] == "5"
        assert "is not used" not in result.output

    def test_what_deploy_always_sent_can_be_changed(self, calls):
        write("api: {service: {type: NodePort}, image: {pullPolicy: IfNotPresent}}\n")
        assert deploy(*NO_SASL).exit_code == 0
        values = set_map(calls[0]["cmd"])
        assert "api.service.type" not in values and "api.image.pullPolicy" not in values
        assert values["worker.image.pullPolicy"] == "Always"

    def test_more_files_come_after_the_projects(self, calls):
        write("worker: {replicaCount: 3}\n")
        write("worker: {replicaCount: 9}\n", "deploy/prod.yaml")
        result = deploy(*NO_SASL, "--values", "deploy/prod.yaml", "--dry-run")
        cmd = calls[0]["cmd"]
        assert [cmd[i + 1] for i, a in enumerate(cmd) if a == "-f"] == [
            "deploy/values.yaml",
            "deploy/prod.yaml",
        ]
        assert "worker.replicaCount = 9 (deploy/prod.yaml)" in flat(result)

    def test_set_beats_everything(self, calls):
        write("worker: {replicaCount: 3}\n")
        result = deploy(*NO_SASL, "--workers", "5", "--set", "worker.replicaCount=7,api.x={a,b}")
        assert result.exit_code == 0, result.output
        assert sets(calls[0]["cmd"])[-2:] == ["worker.replicaCount=7", "api.x={a,b}"]

    def test_a_password_given_with_set_is_not_shown(self, calls):
        result = deploy(*BASE, "--set", r"kafka.sasl.password=a\,b")
        assert result.exit_code == 0, result.output
        assert secrets(calls[0]) == {"kafka.sasl.password": "a,b"}
        assert r"a\,b" not in result.output and not any("a\\,b" in a for a in calls[0]["cmd"])

    def test_a_password_keeps_its_commas_and_backslashes(self, calls):
        password = r"a\b,c\\d"
        assert deploy(*BASE, "--kafka-password", password).exit_code == 0
        assert secrets(calls[0]) == {"kafka.sasl.password": password}

    def test_a_list_in_the_file_replaces_deploys_item(self, calls):
        write("global: {imagePullSecrets: [{name: mine}]}\n")
        assert deploy(*NO_SASL, "--project", "p").exit_code == 0
        assert not any("imagePullSecrets" in pair for pair in sets(calls[0]["cmd"]))

    def test_a_typed_registry_or_project_names_the_images(self, calls):
        write("worker: {image: {repository: elsewhere/worker}}\n")
        assert deploy(*NO_SASL).exit_code == 0
        assert set_map(calls[0]["cmd"])["worker.image.repository"].startswith("reg.local/")
        env = {"REGISTRY": "env.local", "KAFKA_BOOTSTRAP_SERVERS": "k:1"}
        result = harness.runner.invoke(
            harness.app, ["deploy", "--no-kafka-sasl"], env={**env, "NAMESPACE": "n"}
        )
        assert result.exit_code == 0, result.output
        assert "worker.image.repository" not in set_map(calls[3]["cmd"])


class TestWhatTheFileDecides:
    """Deploy's own checks look at the setting the release will use, wherever it comes from."""

    def test_keda_and_its_settings(self, calls, monkeypatch):
        write("worker: {keda: {enabled: true, pollingInterval: 30, maxReplicaCount: 8}}\n")
        monkeypatch.setenv("KEDA_ENABLED", "false")
        monkeypatch.setenv("KEDA_MIN_REPLICAS", "2")
        result = deploy(*NO_SASL)
        values = set_map(calls[0]["cmd"])
        assert values["worker.keda.minReplicaCount"] == "2"
        assert "worker.keda.enabled" not in values and "worker.replicaCount" not in values
        assert "worker.keda.maxReplicaCount" not in values
        assert "worker.keda.enabled = True" in result.output

    def test_keda_from_set(self, calls):
        assert deploy(*NO_SASL, "--set", "worker.keda.enabled=true").exit_code == 0
        assert "worker.keda.minReplicaCount" in set_map(calls[0]["cmd"])

    def test_kafka(self, calls):
        write("kafka: {external: {bootstrapServers: 'f:1'}, sasl: {existingSecret: creds}}\n")
        result = deploy("--registry", "reg.local")
        assert result.exit_code == 0, result.output
        assert "kafka.external.bootstrapServers" not in set_map(calls[0]["cmd"])

    def test_an_external_database(self, calls, monkeypatch):
        cluster_answers(monkeypatch, stdout="1Gi ")
        write("postgresql: {enabled: false, external: {host: db.lab, existingSecret: s}}\n")
        result = deploy(*NO_SASL)
        assert result.exit_code == 0, result.output
        assert "Configuring external PostgreSQL: db.lab:5432" in result.output
        assert not any("persistence" in pair for pair in sets(calls[0]["cmd"]))

    def test_the_api_token_and_the_hosts(self, calls):
        write("auth: {existingSecret: tok}\ningress: {apiHost: api.lab, tlsSecret: t}\n")
        result = deploy(*NO_SASL, "--platform", "kubernetes", "--ingress-class", "nginx")
        assert result.exit_code == 0, result.output
        assert "No API token" not in result.output and "https://api.lab" in result.output

    def test_postgres_image(self, calls, monkeypatch):
        write("postgresql: {image: {tag: '16'}}\n")
        monkeypatch.setenv("POSTGRES_IMAGE", "postgres:15-alpine")
        assert deploy(*NO_SASL).exit_code == 0
        values = set_map(calls[0]["cmd"])
        assert values["postgresql.image.repository"] == "postgres"
        assert "postgresql.image.tag" not in values


class TestEnvSettings:
    def test_settings_init_writes_reach_the_chart(self, calls, monkeypatch):
        monkeypatch.setenv("KAFKA_SECURITY_PROTOCOL", "SASL_SSL")
        monkeypatch.setenv("LOG_LEVEL", "DEBUG")
        monkeypatch.setenv("ENVIRONMENT", "staging")
        monkeypatch.setenv("ELASTIC_LOG_CA_CERTS", "")
        assert deploy(*NO_SASL).exit_code == 0
        values = set_map(calls[0]["cmd"])
        assert values["kafka.sasl.securityProtocol"] == "SASL_SSL"
        assert values["reflowManager.logLevel"] == "DEBUG"
        assert values["observability.environment"] == "staging"
        assert "observability.elasticLog.caCerts" not in values

    def test_the_scaffolded_local_is_not_production(self, calls, monkeypatch):
        monkeypatch.setenv("ENVIRONMENT", "local")
        assert deploy(*NO_SASL).exit_code == 0
        assert "observability.environment" not in set_map(calls[0]["cmd"])

    def test_the_shell_is_not_called_env_file(self, calls, monkeypatch):
        write("worker: {replicaCount: 3}\n")
        monkeypatch.setattr(helm_values, "SHELL_ENV", frozenset({"WORKERS"}))
        monkeypatch.setenv("WORKERS", "2")
        assert "; environment (WORKERS) is not used" in flat(deploy(*NO_SASL))


class TestMistakes:
    @pytest.mark.parametrize(
        "text, reason",
        [
            ("worker: {replicaCount: 3\n", "Could not read the values file deploy/values.yaml"),
            ("- worker\n", "must hold settings such as `worker:`"),
        ],
    )
    def test_a_broken_file(self, calls, text, reason):
        write(text)
        result = deploy(*NO_SASL)
        assert result.exit_code == 1 and reason in flat(result) and calls == []

    def test_the_scaffolded_file_changes_nothing(self, calls):
        write("# worker: {replicaCount: 3}\n")
        assert deploy(*NO_SASL).exit_code == 0
        assert set_map(calls[0]["cmd"])["worker.replicaCount"] == "1"

    def test_a_missing_file(self, calls):
        result = deploy(*NO_SASL, "-f", "nope.yaml")
        assert result.exit_code == 1 and "nope.yaml: No such file" in flat(result)

    def test_set_without_a_value(self, calls):
        result = deploy(*NO_SASL, "--set", "worker.replicaCount")
        assert result.exit_code == 1 and "--set takes key=value" in flat(result) and calls == []


class TestDiskOfAnExistingDatabase:
    SIZE = "postgresql.primary.persistence.size"

    @staticmethod
    def ask_for(**persistence: str) -> None:
        values: Dict[str, Any] = {"postgresql": {"primary": {"persistence": persistence}}}
        write(yaml.safe_dump(values))

    def test_a_smaller_one_is_refused(self, calls, monkeypatch):
        cluster_answers(monkeypatch, stdout="10Gi ")
        self.ask_for(size="5Gi")
        result = deploy(*NO_SASL)
        assert result.exit_code == 1 and calls == []
        assert "is 10Gi and cannot shrink to 5Gi" in flat(result)

    def test_a_larger_one_says_how(self, calls, monkeypatch):
        cluster_answers(monkeypatch, stdout="1Gi fast")
        result = deploy(*NO_SASL, "--namespace", "team", "--set", f"{self.SIZE}=20Gi")
        assert result.exit_code == 1 and calls == []
        shown = flat(result)
        assert "kubectl patch pvc data-reflowfy-postgresql-0 -n team" in shown
        assert '"storage": "20Gi"' in shown and "--cascade=orphan" in shown

    def test_the_same_size_written_differently_is_kept_as_it_is(self, calls, monkeypatch):
        cluster_answers(monkeypatch, stdout="1Gi fast")
        self.ask_for(size="1024Mi", storageClass="fast")
        result = deploy(*NO_SASL)
        assert result.exit_code == 0, result.output
        # Kubernetes compares amounts, and the file has the setting: nothing to send.
        assert self.SIZE not in set_map(calls[0]["cmd"])

    def test_not_a_size(self, calls, monkeypatch):
        cluster_answers(monkeypatch, stdout="1Gi ")
        self.ask_for(size="big")
        assert "big is not a disk size such as 10Gi" in flat(deploy(*NO_SASL))

    def test_its_storage_class_is_kept(self, calls, monkeypatch):
        cluster_answers(monkeypatch, stdout="1Gi fast")
        assert deploy(*NO_SASL).exit_code == 0
        values = set_map(calls[0]["cmd"])
        assert values["postgresql.primary.persistence.storageClass"] == "fast"

    @pytest.mark.parametrize("now, shown", [("fast", "fast"), ("", "(none)")])
    def test_another_storage_class_is_refused(self, calls, monkeypatch, now, shown):
        cluster_answers(monkeypatch, stdout=f"1Gi {now}")
        self.ask_for(storageClass="slow")
        result = deploy(*NO_SASL)
        assert result.exit_code == 1 and calls == []
        assert f"is on storage class {shown}, and Kubernetes cannot move it to slow" in flat(result)


RENDERED = """---
# Source: reflowfy/templates/secret.yaml
kind: Secret
metadata: {name: s}
data: {password: aHVudGVyMg==}
---
kind: Secret
metadata: {name: empty}
---
kind: Service
metadata: {name: api}
"""


class TestDryRun:
    def test_shows_the_settings_and_the_manifests_and_changes_nothing(self, calls, monkeypatch):
        ran = []

        def template(cmd, **kwargs):
            ran.append(cmd)
            return subprocess.CompletedProcess(cmd, 0, stdout=RENDERED, stderr="")

        monkeypatch.setattr(deploy_mod.subprocess, "run", template)
        write("worker: {nodeSelector: {}, tolerations: [{key: etl}]}\n")
        result = deploy(*BASE, "--workers", "4", "--dry-run", "--set", "a.b=1")
        assert result.exit_code == 0, result.output
        (cmd,) = ran  # helm template alone: no upgrade, no Routes
        assert cmd[:3] == ["helm", "template", "reflowfy"]
        shown = flat(result)
        assert "worker.replicaCount = 4 (--workers)" in shown
        assert 'worker.tolerations = [{"key": "etl"}] (deploy/values.yaml)' in shown
        assert (
            "a.b = 1 (--set)" in shown
            and "api.service.type = ClusterIP (deploy's default)" in shown
        )
        assert "kafka.sasl.password = *** (--kafka-password)" in shown
        assert "aHVudGVyMg" not in shown and "kpw" not in shown
        assert "kind: Service" in shown and "nothing was changed" in shown
        assert "Deployment Complete" not in shown

    def test_a_chart_that_does_not_render(self, calls, monkeypatch):
        monkeypatch.setattr(
            deploy_mod.subprocess,
            "run",
            lambda cmd, **kw: subprocess.CompletedProcess(cmd, 1, stdout="", stderr="Error: bad"),
        )
        result = deploy(*NO_SASL, "--dry-run")
        assert result.exit_code == 1 and "could not render the chart: Error: bad" in flat(result)


def test_every_setting_init_writes_is_one_of_the_chart():
    """The scaffolded file, uncommented, holds the chart's own defaults."""
    package = Path(deploy_mod.__file__).parents[2]
    text = (package / "templates/deploy_values.yaml.template").read_text()
    assert yaml.safe_load(text) is None
    lines = [line[1:] for line in text.splitlines() if line.startswith("#") and line[1:2] != " "]
    nested = [line[1:] for line in text.splitlines() if line.startswith("#  ")]
    body = [line[1:] for line in text.splitlines() if line[1:] in lines + nested]
    scaffold = helm_values.flatten(yaml.safe_load("\n".join(body)))
    chart = helm_values.flatten(yaml.safe_load((package / "helm/reflowfy/values.yaml").read_text()))
    blank_in_the_subchart = "postgresql.primary.persistence.storageClass"
    assert scaffold.pop(blank_in_the_subchart) == ""
    assert len(scaffold) > 15

    def normal(value: Any) -> str:
        return {"1000m": "1", "2000m": "2"}.get(str(value), str(value))

    for key, value in scaffold.items():
        assert normal(value) == normal(chart[key]), key


class TestInit:
    def test_writes_the_file_and_never_replaces_it(self, calls):
        init = ["init", ".", "--no-lock", "--agent", "none"]
        result = harness.runner.invoke(harness.app, init)
        path = Path("deploy/values.yaml")
        assert "Created deploy/values.yaml" in result.output and "keda" in path.read_text()
        path.write_text("worker: {}\n")
        harness.runner.invoke(harness.app, init)
        assert path.read_text() == "worker: {}\n"

    def test_a_file_in_the_way_is_a_warning(self, calls):
        Path("deploy").write_text("")
        result = harness.runner.invoke(harness.app, ["init", ".", "--no-lock", "--agent", "none"])
        assert result.exit_code == 0 and "Could not create deploy/values.yaml" in result.output
