"""`reflowfy deploy`: who wins between .env, deploy/values.yaml, options and --set."""

import json
import subprocess
from pathlib import Path
from typing import Any, Dict

import pytest
import yaml

import reflowfy.cli.helm_values as helm_values
from reflowfy.cli.deploy_values import CHART_VALUES
from reflowfy.cli.commands import deploy as deploy_mod
from reflowfy.cli.project import template_path as project_template
import test_cli_deploy_unit as harness
from test_cli_deploy_unit import BASE, cluster_answers, deploy, secrets, set_map, sets

calls = harness.calls  # the fixture

NO_SASL = ["--registry", "reg.local", "--kafka", "k:9092", "--no-kafka-sasl"]


@pytest.fixture(autouse=True)
def _no_developer_settings(monkeypatch):
    for name in CHART_VALUES:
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

    @pytest.mark.parametrize("own", [False, True])
    def test_a_deploy_from_a_folder_below_uses_the_same_settings(self, calls, monkeypatch, own):
        """It took the .env above and left out, without a word, the chart settings beside it."""
        above = Path(write("worker: {replicaCount: 3}\n")).absolute()
        Path(".env").write_text("REGISTRY=reg.local\nORDERS_URL=x\n")
        Path(".env.pipelines").write_text("SHOP_URL=y\n")
        Path("src").mkdir()
        monkeypatch.chdir("src")
        if own:
            write("worker: {replicaCount: 4}\n")

        result = deploy(*NO_SASL)

        assert result.exit_code == 0, result.output
        cmd = calls[0]["cmd"]
        assert cmd[cmd.index("-f") + 1] == ("deploy/values.yaml" if own else above.as_posix())
        assert "Not sent to the cluster: SHOP_URL, ORDERS_URL." in flat(result)

    def test_a_typed_option_beats_the_file(self, calls):
        write("worker: {replicaCount: 3}\n")
        result = deploy(*NO_SASL, "--workers", "5")
        assert set_map(calls[0]["cmd"])["worker.replicaCount"] == "5"
        assert "is not used" not in result.output

    def test_the_tag_shown_is_the_one_deployed(self, calls):
        """The panel named the package's version while the file's tag was deployed."""
        version = harness.reflowfy.__version__
        assert f"(tag: {version})" in flat(deploy(*NO_SASL))
        write("api: {image: {tag: 7}}\n")
        assert f"(tag: 7, {version})" in flat(deploy(*NO_SASL))
        assert "(tag: 8)" in flat(deploy(*NO_SASL, "--tag", "8"))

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

    def test_a_list_in_the_file_replaces_deploys_item(self, calls, monkeypatch):
        monkeypatch.setenv("IMAGE_PULL_SECRET", "envs")
        assert deploy(*NO_SASL).exit_code == 0
        assert set_map(calls[0]["cmd"])["global.imagePullSecrets[0].name"] == "envs"
        write("global: {imagePullSecrets: [{name: mine}]}\n")
        assert deploy(*NO_SASL).exit_code == 0
        assert not any("imagePullSecrets" in pair for pair in sets(calls[-1]["cmd"]))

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

    @pytest.mark.parametrize(
        "project, options, replaced",
        [
            ("", ["--namespace", "n"], True),  # the namespace names the images
            ("p", ["--namespace", "n"], False),  # it does not
            ("p", ["--project", "q"], True),
        ],
    )
    def test_only_an_option_that_names_the_images_replaces_them(
        self, calls, monkeypatch, project, options, replaced
    ):
        write("worker: {image: {repository: mine/w}}\n")
        monkeypatch.setenv("REGISTRY", "env.local")
        monkeypatch.setenv("PROJECT", project)
        assert deploy("--kafka", "k:1", "--no-kafka-sasl", *options).exit_code == 0
        assert ("worker.image.repository" in set_map(calls[0]["cmd"])) is replaced


class TestCredentialOrExistingSecret:
    """The chart always prefers an existing secret, so the weaker of the two must be left out."""

    @pytest.mark.parametrize(
        "text, env, options, token, secret",
        [
            ("{apiToken: file}", "envs", [], None, ""),
            ("{existingSecret: file}", "", ["--api-token", "typed"], "typed", ""),
            ("{existingSecret: file}", "", ["--set", "auth.apiToken=set"], "set", ""),
            ("{apiToken: a, existingSecret: b}", "", [], None, None),  # the chart decides
            ("{}", "envs", [], None, "envs"),
            ("{apiToken: '', existingSecret: ''}", "envs", [], None, "envs"),  # blank: nothing
            ("{apiToken: file}", "", ["--api-token-secret", "typed"], None, "typed"),
        ],
    )
    def test_the_stronger_place_wins(self, calls, monkeypatch, text, env, options, token, secret):
        write(f"auth: {text}\n")
        monkeypatch.setenv("REFLOWFY_API_TOKEN_SECRET", env)
        result = deploy(*NO_SASL, *options)
        assert result.exit_code == 0 and "No API token" not in result.output, result.output
        assert set_map(calls[0]["cmd"]).get("auth.existingSecret") == secret
        sent = secrets(calls[0]) if token else {}
        assert sent.get("auth.apiToken") == token

    @pytest.mark.parametrize(
        "text, options, password, secret",
        [
            ("existingSecret: s", [], None, None),
            ("host: h", ["--set", "postgresql.external.password=x"], "x", None),
            ("existingSecret: s", ["--set", "postgresql.external.password=x"], "x", ""),
            ("host: h", [], "env", None),
        ],
    )
    def test_an_external_database(self, calls, monkeypatch, text, options, password, secret):
        write(f"postgresql: {{enabled: false, external: {{{text}}}}}\n")
        monkeypatch.setenv("DATABASE_URL", "postgresql://u:env@db/d")
        result = deploy(*NO_SASL, *options)
        assert result.exit_code == 0, result.output
        assert set_map(calls[0]["cmd"]).get("postgresql.external.existingSecret") == secret
        sent = secrets(calls[0]) if password else {}
        assert sent.get("postgresql.external.password") == password

    @pytest.mark.parametrize(
        "text, env, key",
        [
            ("kafka: {sasl: {password: '', existingSecret: ''}}", "KAFKA_SASL_PASSWORD", "kafka.sasl.password"),
            ("postgresql: {auth: {password: ''}}", "POSTGRES_PASSWORD", "postgresql.auth.password"),
        ],
    )  # fmt: skip
    def test_a_blank_copied_from_the_chart_hides_nothing(self, calls, monkeypatch, text, env, key):
        write(text)
        monkeypatch.setenv("KAFKA_SASL_PASSWORD", "k")
        monkeypatch.setenv(env, "from-env")
        result = deploy("--registry", "reg.local", "--kafka", "k:9092")
        assert result.exit_code == 0, result.output
        assert secrets(calls[0])[key] == "from-env"

    def test_a_token_removed_with_set_is_no_token(self, calls):
        write("auth: {apiToken: file}\n")
        result = deploy(*NO_SASL, "--set", "auth.apiToken=null")
        assert "No API token" in flat(result)
        assert calls[0]["values"] == {"auth": {"apiToken": None}}  # null, not a text


class TestDatabasePasswordOrExistingSecret:
    SECRET = "postgresql.auth.existingSecret"

    @pytest.mark.parametrize(
        ("options", "used"),
        [
            ([], "secret"),  # the file beats POSTGRES_PASSWORD of .env
            (["--postgres-password", "typed"], "password"),
            (["--set", f"{SECRET}=other"], "secret"),
        ],
    )
    def test_the_stronger_place_wins(self, calls, monkeypatch, options, used):
        write("postgresql: {auth: {existingSecret: pg}}\n")
        monkeypatch.setenv("POSTGRES_PASSWORD", "from-env")
        assert deploy(*NO_SASL, *options).exit_code == 0
        sent = secrets(calls[0])
        if used == "password":
            auth = "postgresql.auth"
            assert sent == {f"{auth}.password": "typed", f"{auth}.postgresPassword": "typed"}
            assert set_map(calls[0]["cmd"])[self.SECRET] == ""
        else:
            assert sent == {}

    @pytest.mark.parametrize("from_env", ["", "from-env"])
    def test_a_password_from_set_is_used_for_both_users(self, calls, monkeypatch, from_env):
        """The superuser's used to stay the chart's public default when the Secret lost."""
        write("postgresql: {auth: {existingSecret: pg}}\n")
        monkeypatch.setenv("POSTGRES_PASSWORD", from_env)
        assert deploy(*NO_SASL, "--set", "postgresql.auth.password=setpw").exit_code == 0
        sent = secrets(calls[0])
        assert sent["postgresql.auth.password"] == "setpw"
        assert sent["postgresql.auth.postgresPassword"] == "setpw"
        assert set_map(calls[0]["cmd"])[self.SECRET] == ""

    def test_the_route_accepts_the_secret(self, calls):
        write("postgresql: {route: {enabled: true}, auth: {existingSecret: pg}}\n")
        result = deploy(*NO_SASL)
        assert result.exit_code == 0, result.output
        assert set_map(calls[0]["cmd"])["postgresql.tls.enabled"] == "true"


class TestDatabaseRoute:
    ON = "postgresql: {route: {enabled: true}, auth: {password: file-pw}}\n"

    def test_the_file_turns_it_on(self, calls):
        write(self.ON)
        result = deploy(*NO_SASL)
        assert result.exit_code == 0, result.output
        assert set_map(calls[0]["cmd"])["postgresql.tls.enabled"] == "true"

    def test_and_off(self, calls, monkeypatch):
        write("postgresql: {route: {enabled: false}}\n")
        monkeypatch.setenv("POSTGRES_ROUTE_ENABLED", "true")
        assert deploy(*NO_SASL, "--platform", "kubernetes").exit_code == 0
        assert "postgresql.tls.enabled" not in set_map(calls[0]["cmd"])

    def test_the_file_cannot_ask_for_it_outside_openshift(self, calls):
        write(self.ON)
        result = deploy(*NO_SASL, "--platform", "kubernetes")
        assert result.exit_code == 1 and "creates an OpenShift Route" in flat(result)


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
        assert values["observability.logLevel"] == "DEBUG"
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
            ("a: 1\nb: *hunter2\n", "line 2 is not valid YAML"),  # nothing of the line is shown
            ("a: !hunter2 x\n", "line 1 is not valid YAML"),
            ("worker: {keda.enabled: true}\n", "keda.enabled as nested settings, keda: {enabled"),
            ("worker: {keda: {enabled: 'false'}}\n", "must be true or false, without quotes"),
            ("postgresql: {primary: {persistence: }}\n", "persistence has no settings below it"),
            ("auth: {apiToken: 123}\n", "Put 'single quotes' around it"),
            ("observability:\n", "observability has no settings below it"),
            ("a: \x01\n", "it is not valid YAML"),
            ("worker.keda.enabled: true\n", "nested settings, worker: {keda: {enabled: ...}}"),
            ("worker:\n", "deploy/values.yaml: worker has no settings below it"),
        ],
    )
    def test_a_broken_file(self, calls, text, reason):
        write(text)
        result = deploy(*NO_SASL)
        assert result.exit_code == 1 and reason in flat(result) and calls == []
        assert "hunter2" not in result.output

    @pytest.mark.parametrize(
        "option, reason",
        [
            ("kafka.sasl.password=ab,hunter2", "Write a comma inside a value as \\,"),
            ("x.env[0].password=hunter2", "put this list in a values file"),
            ("x[0].name=DB_PASSWD,x[0].value=hunter2", "put this list in a values file"),
            ("x[0].value=hunter2", "put this list in a values file"),  # the name is in the file
            ("x[0].name=A,x[0].value=http://u:hunter2@h", "put this list in a values file"),
            ("postgresql.primary.persistence=null", "name a setting below it"),
        ],
    )
    def test_a_credential_in_a_mistaken_set_is_not_shown(self, calls, option, reason):
        result = deploy(*NO_SASL, "--set", option)
        assert result.exit_code == 1 and reason in flat(result) and calls == []
        assert "hunter2" not in result.output

    def test_a_file_is_judged_by_the_chart_that_is_installed(self, calls, monkeypatch, tmp_path):
        """A project with a chart of its own had its file judged by the packaged one."""
        chart = tmp_path / "helm/reflowfy"
        chart.mkdir(parents=True)
        (chart / "values.yaml").write_text("mine: {size: 1}\n")
        monkeypatch.setattr(deploy_mod, "get_helm_chart_path", lambda: chart)
        write("mine:\n")
        result = deploy(*NO_SASL)
        assert result.exit_code == 1 and "mine has no settings below it" in flat(result)

    def test_a_later_file_replaces_a_section_or_fills_a_value(self, calls):
        write("worker: {keda: {pollingInterval: 9}}\nextra: 1\n")
        write("worker: {keda: 0}\nextra: {a: 1}\n", "b.yaml")
        write("worker: {keda: {cooldownPeriod: 7}}\n", "c.yaml")
        shown = flat(deploy(*NO_SASL, "-f", "b.yaml", "-f", "c.yaml", "--dry-run"))
        assert "worker.keda.cooldownPeriod = 7 (c.yaml)" in shown and "extra.a = 1" in shown
        assert "pollingInterval" not in shown and "extra = " not in shown

    def test_an_empty_section_in_a_later_file_changes_nothing(self, calls):
        write("worker: {replicaCount: 3, image: {pullPolicy: Never}}\n")
        write("worker: {image: {}}\n", "b.yaml")
        write("worker: {}\n", "c.yaml")
        assert deploy(*NO_SASL, "-f", "b.yaml", "-f", "c.yaml").exit_code == 0
        sent = set_map(calls[0]["cmd"])
        assert not {"worker.replicaCount", "worker.image.pullPolicy"} & set(sent)

    def test_lists_with_nothing_to_hide_can_be_set(self, calls):
        pairs = "global.imagePullSecrets[0].name=my-secret,x.env[0].name=MODE,x.env[0].value=a"
        assert deploy(*NO_SASL, "--set", pairs).exit_code == 0
        assert sets(calls[0]["cmd"])[-3:] == pairs.split(",")

    def test_limits_can_be_removed(self, calls):
        write("worker: {resources: {limits: }}\n")
        assert deploy(*NO_SASL, "--set", "api.resources.limits=null").exit_code == 0

    def test_two_files_in_one_option(self, calls):
        result = deploy(*NO_SASL, "-f", "a.yaml,b.yaml")
        assert result.exit_code == 1 and "give each file its own --values" in flat(result)

    def test_a_switch_named_like_a_credential_stays_a_switch(self, calls):
        assert deploy(*NO_SASL, "--set", "postgresql.auth.usePasswordFiles=false").exit_code == 0
        # In the secrets file it would be a text, which is "on" for the chart.
        assert "postgresql.auth.usePasswordFiles=false" in sets(calls[0]["cmd"])

    def test_a_password_in_an_address_is_a_credential(self, calls, monkeypatch):
        write("observability: {otel: {endpoint: 'http://u:hunter2@o'}}\n")
        monkeypatch.setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://other")
        result = deploy(*NO_SASL, "--elastic-log-url", "http://u:hunter3@es:9200", "--dry-run")
        assert secrets(calls[0]) == {"observability.elasticLog.url": "http://u:hunter3@es:9200"}
        assert "hunter" not in result.output + " ".join(calls[0]["cmd"])

    def test_a_text_where_deploy_has_settings_to_add(self, calls):
        write("postgresql: {image: mine}\n")
        result = deploy(*NO_SASL, "--postgres-image", "pg:1")
        assert result.exit_code == 1 and "postgresql.image has no settings below" in flat(result)
        write("extraEnvFrom:\n")  # its items commented out: helm's own error named neither
        result = deploy(*NO_SASL, "--env-from-secret", "pipes")
        assert result.exit_code == 1 and "extraEnvFrom has no settings below" in flat(result)

    def test_a_password_that_is_the_word_null(self, calls):
        assert deploy(*BASE, "--kafka-password", "null").exit_code == 0
        assert secrets(calls[0]) == {"kafka.sasl.password": "null"}

    def test_a_key_with_a_dot_in_its_name(self, calls):
        write("ingress: {annotations: {example.com/size: 1}}\n")
        result = deploy(
            *NO_SASL, "--set", r"ingress.annotations.example\.com/token-ttl=5", "--dry-run"
        )
        assert r"ingress.annotations.example\.com/size = 1" in flat(result)
        assert calls[0]["values"]["ingress"]["annotations"] == {"example.com/token-ttl": "5"}

    def test_the_scaffolded_file_changes_nothing(self, calls):
        write(project_template("deploy_values.yaml.template").read_text())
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
        assert set_map(calls[0]["cmd"])[self.SIZE] == "1Gi"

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

    @pytest.mark.parametrize(
        "now, text",
        [
            ("1Gi fast", "{persistence: {size: , storageClass: ''}}"),
            ("1Gi fast", "{persistence: {size: ''}}"),
        ],
    )
    def test_a_blank_in_the_file_does_not_undo_it(self, calls, monkeypatch, now, text):
        cluster_answers(monkeypatch, stdout=now)
        write(f"postgresql: {{primary: {text}}}\n")
        assert deploy(*NO_SASL).exit_code == 0
        values = set_map(calls[0]["cmd"])
        assert values[self.SIZE] == "1Gi"
        assert values["postgresql.primary.persistence.storageClass"] == "fast"

    @pytest.mark.parametrize(
        "now, setting, reason",
        [
            ("1Gi fast", "global.storageClass=slow", "cannot move it to slow"),
            ("1Gi ", "global.defaultStorageClass=slow", "cannot move it to slow"),
            ("1Gi fast", "postgresql.primary.persistence.enabled=false", "cannot take it away"),
            ("1Gi fast", "postgresql.architecture=replication", "with an empty one"),
            ("1Gi fast", "postgresql.fullnameOverride=db", "with an empty one"),
            ("1Gi fast", "global.postgresql.fullnameOverride=db", "with an empty one"),
            ("1Gi fast", "postgresql.primary.persistence.existingClaim=c", "cannot take it away"),
        ],
    )
    def test_other_ways_to_change_it(self, calls, monkeypatch, now, setting, reason):
        cluster_answers(monkeypatch, stdout=now)
        result = deploy(*NO_SASL, "--set", setting)
        assert result.exit_code == 1 and reason in flat(result) and calls == []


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


def test_credentials_in_lists_and_variables_are_hidden():
    listed = {"env": [{"name": "DB_PASSWORD", "value": "x"}, {"name": "A", "value": 1}], "on": [2]}
    assert json.loads(helm_values._masked([listed], "x")) == [
        {"env": [{"name": "DB_PASSWORD", "value": "***"}, {"name": "A", "value": 1}], "on": [2]}
    ]
    manifest = (
        "kind: Pod\nenv:\n  - name: MY_API_KEY\n    value: x1\n"
        "  - name: TLS_SECRET\n    value: |-\n      x2\n\n      x3\n"
        "  - name: B\n    value: http://u:x4@h/y1\n"
        "  - name: my.api-token\n    value: x5\n  - name: AWS_ACCESS_KEY\n    value: x6\n"
        'metadata:\n  annotations:\n    lab/vault-token: x7\n    "db.password": "x8"\n'
        "triggers:\n  - password: |-\n        x9\n    user: y2\n"
        "automountServiceAccountToken: false\nsecretKeyRef: {key: password}\n"
        "token: |-\n  \tx9\n"
        "usePasswordFiles: true\n\n"
    )
    shown = helm_values.hide_secrets(manifest)
    assert not any(f"x{n}" in shown for n in range(1, 10)) and "@h/y1" in shown
    assert "user: y2" in shown and "Token: false" in shown and "{key: password}" in shown
    assert "usePasswordFiles: true" in shown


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

    def test_a_file_in_the_way_is_an_error(self, calls):
        Path("deploy").write_text("")
        result = harness.runner.invoke(harness.app, ["init", ".", "--no-lock", "--agent", "none"])
        assert result.exit_code == 1 and "Could not make the project" in result.output
