"""Deploy Reflowfy to Kubernetes/OpenShift using Helm."""

import json
import os
import re
import subprocess
import tempfile
import typer
from datetime import datetime, timezone
from enum import Enum
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import urlparse

import reflowfy
from reflowfy.cli.utils import console, get_helm_chart_path, require_tool
from reflowfy.cli.deploy_values import chart_values, pipelines_env_note
from reflowfy.cli.history_values import history_notes, history_values
from reflowfy.cli.project import RELEASE, image_repository, require_registry


class Platform(str, Enum):
    """Where the release runs: decides how the services are reached from outside."""

    openshift = "openshift"  # Routes, created with `oc`
    kubernetes = "kubernetes"  # Rancher (RKE2, K3s) or any other cluster: an Ingress


_SECRET_KEY_MARKERS = ("password", "secret", "token")


def _masked(cmd: List[str]) -> List[str]:
    """The helm command for display: --set values of secret keys replaced by ****."""
    shown: List[str] = []
    for arg in cmd:
        key, sep, value = arg.partition("=")
        if (
            sep
            and value
            and shown
            and shown[-1] == "--set"
            and any(m in key.lower() for m in _SECRET_KEY_MARKERS)
        ):
            arg = f"{key}=****"
        shown.append(arg)
    return shown


def _is_secret_key(key: str) -> bool:
    """A key whose value is a credential: judged by its last part, so the *name* of a
    secret (``existingSecret``, ``imagePullSecrets[0].name``) stays an argument —
    a ``[0]`` index in a values file would not be a list index."""
    leaf = key.rsplit(".", 1)[-1].lower()
    return "password" in leaf or "token" in leaf


def split_secrets(cmd: List[str]) -> Tuple[List[str], Dict[str, Any]]:
    """The helm command without its secret ``--set`` pairs, and those as nested values.

    A ``--set kafka.sasl.password=…`` argument is visible to every user of the machine
    (``ps``, ``/proc/<pid>/cmdline``) while helm runs; a values file readable only by
    its owner is not. ``a.b.c=v`` becomes ``{"a": {"b": {"c": "v"}}}``, the value kept
    a string (as ``--set-string``: a password of digits must not become a number).
    """
    public: List[str] = []
    values: Dict[str, Any] = {}
    i = 0
    while i < len(cmd):
        arg = cmd[i]
        nxt = cmd[i + 1] if i + 1 < len(cmd) else ""
        key, sep, value = nxt.partition("=")
        if arg == "--set" and sep and value and _is_secret_key(key):
            node = values
            *parents, leaf = key.split(".")
            for part in parents:
                node = node.setdefault(part, {})
            node[leaf] = value
            i += 2
            continue
        public.append(arg)
        i += 1
    return public, values


def _set_pair(key: str, value: str) -> List[str]:
    """``--set key=value`` holding exactly ``value``: helm reads ``{a}`` as a list (a
    ClickHouse cluster may be the macro ``{cluster}``) and ``,`` as the next pair. A
    credential stays as it is: ``split_secrets`` moves it to a file, which has no escapes."""
    if not _is_secret_key(key):
        value = re.sub(r"([\\,{}])", r"\\\1", value)
    return ["--set", f"{key}={value}"]


def create_routes(namespace: str) -> None:
    """Expose the API and the manager as OpenShift Routes with `oc`."""
    console.print("\n🌐 Creating OpenShift Routes...", style="blue")
    try:
        routes_ok = True
        for service, route in (
            ("reflowfy-api", "reflowfy-api"),
            ("reflowfy-reflow-manager", "reflowfy-manager"),
        ):
            result = subprocess.run(
                ["oc", "expose", f"svc/{service}", f"--name={route}", "-n", namespace],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
                text=True,
            )
            # A route left by an earlier deploy is fine; anything else is not.
            if result.returncode != 0 and "AlreadyExists" not in (result.stderr or ""):
                routes_ok = False
                console.print(
                    f"⚠️ Could not create route {route}: {(result.stderr or '').strip()}",
                    style="yellow",
                )
        if routes_ok:
            console.print("✅ Routes created/verified", style="green")
    except FileNotFoundError:
        console.print("⚠️ 'oc' command not found. Skipping route creation.", style="yellow")


def next_steps(
    platform: Platform, namespace: str, api_host: Optional[str], manager_host: Optional[str]
) -> str:
    """The commands the final panel shows, for the client the platform's users have."""
    if platform is Platform.openshift:
        return f"""📋 Check status:
   oc get pods -n {namespace}
   oc get routes -n {namespace}

📊 KEDA status (if enabled):
   oc get scaledobject -n {namespace}"""
    ingress = f"\n   kubectl get ingress -n {namespace}" if api_host or manager_host else ""
    api = api_host or f"kubectl port-forward -n {namespace} svc/reflowfy-api 8000:8000"
    manager = (
        manager_host or f"kubectl port-forward -n {namespace} svc/reflowfy-reflow-manager 8001:8001"
    )
    return f"""📋 Check status:
   kubectl get pods -n {namespace}{ingress}

🌐 Reach the services:
   API:     {api}
   Manager: {manager}

📊 KEDA status (if enabled):
   kubectl get scaledobject -n {namespace}"""


def register(app: typer.Typer) -> None:
    """Register the deploy command."""

    @app.command()
    def deploy(
        platform: Platform = typer.Option(
            Platform.openshift,
            "--platform",
            envvar="DEPLOY_PLATFORM",
            help=(
                "The cluster's kind: openshift (exposes the services as Routes with oc) or "
                "kubernetes (Rancher or any other cluster kubectl is logged in to; exposes them "
                "as an Ingress, see --api-host) (or set DEPLOY_PLATFORM in .env)"
            ),
        ),
        api_host: Optional[str] = typer.Option(
            None,
            "--api-host",
            envvar="INGRESS_API_HOST",
            help="Kubernetes: DNS name the Ingress serves the API on (or set INGRESS_API_HOST in .env)",
        ),
        manager_host: Optional[str] = typer.Option(
            None,
            "--manager-host",
            envvar="INGRESS_MANAGER_HOST",
            help="Kubernetes: DNS name the Ingress serves the manager on (or set INGRESS_MANAGER_HOST in .env)",
        ),
        ingress_class: Optional[str] = typer.Option(
            None,
            "--ingress-class",
            envvar="INGRESS_CLASS",
            help="Kubernetes: ingress class, e.g. nginx or traefik; the cluster's default when not set (or set INGRESS_CLASS in .env)",
        ),
        ingress_tls_secret: Optional[str] = typer.Option(
            None,
            "--ingress-tls-secret",
            envvar="INGRESS_TLS_SECRET",
            help="Kubernetes: name of an existing TLS secret the Ingress serves both hosts with (or set INGRESS_TLS_SECRET in .env)",
        ),
        registry: Optional[str] = typer.Option(
            None,
            envvar="REGISTRY",
            help="Registry where images are stored (or set REGISTRY in .env)",
        ),
        project: Optional[str] = typer.Option(
            None, envvar="PROJECT", help="Project/Namespace for image tags (or set PROJECT in .env)"
        ),
        kafka: Optional[str] = typer.Option(
            None,
            envvar="KAFKA_BOOTSTRAP_SERVERS",
            help="External Kafka Broker (or set KAFKA_BOOTSTRAP_SERVERS in .env)",
        ),
        kafka_sasl: bool = typer.Option(
            True,
            "--kafka-sasl/--no-kafka-sasl",
            envvar="KAFKA_SASL_ENABLED",
            help="Enable Kafka SASL authentication",
        ),
        kafka_username: Optional[str] = typer.Option(
            None,
            "--kafka-username",
            envvar="KAFKA_SASL_USERNAME",
            help="Kafka SASL username (or set KAFKA_SASL_USERNAME in .env)",
        ),
        kafka_password: Optional[str] = typer.Option(
            None,
            "--kafka-password",
            envvar="KAFKA_SASL_PASSWORD",
            help="Kafka SASL password. Prefer KAFKA_SASL_PASSWORD in .env: a flag stays in shell history",
        ),
        kafka_existing_secret: Optional[str] = typer.Option(
            None,
            "--kafka-existing-secret",
            envvar="KAFKA_SASL_EXISTING_SECRET",
            help="Name of an existing K8s secret holding Kafka username/password (skips the chart-generated secret)",
        ),
        busybox_image: str = typer.Option(
            "busybox:1.36", envvar="BUSYBOX_IMAGE", help="Busybox image for init containers"
        ),
        namespace: str = typer.Option(
            None, envvar="NAMESPACE", help="Kubernetes namespace (or set NAMESPACE in .env)"
        ),
        image_pull_secret: Optional[str] = typer.Option(
            None, envvar="IMAGE_PULL_SECRET", help="Name of imagePullSecret for private registry"
        ),
        deploy_postgres: bool = typer.Option(
            True,
            envvar="DEPLOY_POSTGRES",
            help="Deploy PostgreSQL (set to False to use external DB)",
        ),
        postgres_image: Optional[str] = typer.Option(
            None, envvar="POSTGRES_IMAGE", help="Custom PostgreSQL image (e.g. myrepo/postgres:14)"
        ),
        pg_route: bool = typer.Option(
            False,
            "--pg-route/--no-pg-route",
            envvar="POSTGRES_ROUTE_ENABLED",
            help="Expose PostgreSQL via an OpenShift passthrough Route for external clients like desktop pgAdmin; requires --postgres-password (or set POSTGRES_ROUTE_ENABLED in .env)",
        ),
        postgres_password: Optional[str] = typer.Option(
            None,
            "--postgres-password",
            envvar="POSTGRES_PASSWORD",
            help="PostgreSQL password for the reflowfy user and superuser; required with --pg-route since the chart default is public (or set POSTGRES_PASSWORD in .env)",
        ),
        keda: bool = typer.Option(
            False,
            "--keda/--no-keda",
            envvar="KEDA_ENABLED",
            help="Enable KEDA autoscaling for workers (or set KEDA_ENABLED in .env)",
        ),
        keda_min: int = typer.Option(
            0,
            "--keda-min",
            envvar="KEDA_MIN_REPLICAS",
            help="KEDA minimum replicas (or set KEDA_MIN_REPLICAS in .env)",
        ),
        keda_max: int = typer.Option(
            100,
            "--keda-max",
            envvar="KEDA_MAX_REPLICAS",
            help="KEDA maximum replicas (or set KEDA_MAX_REPLICAS in .env)",
        ),
        keda_lag_threshold: int = typer.Option(
            10,
            "--keda-lag-threshold",
            envvar="KEDA_LAG_THRESHOLD",
            help="Kafka consumer lag per replica that triggers scale-up (or set KEDA_LAG_THRESHOLD in .env)",
        ),
        kafka_topic: Optional[str] = typer.Option(
            None,
            "--kafka-topic",
            envvar="KAFKA_TOPIC",
            help="Kafka topic name (or set KAFKA_TOPIC in .env)",
        ),
        kafka_group_id: Optional[str] = typer.Option(
            None,
            "--kafka-group-id",
            envvar="KAFKA_GROUP_ID",
            help="Kafka consumer group ID for workers (or set KAFKA_GROUP_ID in .env)",
        ),
        workers: int = typer.Option(
            1,
            "--workers",
            envvar="WORKERS",
            help="Worker replicas when KEDA disabled (or set WORKERS in .env)",
        ),
        tag: Optional[str] = typer.Option(
            None,
            "--tag",
            "-t",
            envvar="IMAGE_TAG",
            help="Specific tag for the Reflowfy images (overrides default version)",
        ),
        log_destination: Optional[str] = typer.Option(
            None,
            "--log-destination",
            envvar="LOG_DESTINATION",
            help="Where logs go: stdout|elastic|both (or set LOG_DESTINATION in .env)",
        ),
        elastic_log_url: Optional[str] = typer.Option(
            None,
            "--elastic-log-url",
            envvar="ELASTIC_LOG_URL",
            help="Elasticsearch URL for log shipping (or set ELASTIC_LOG_URL in .env)",
        ),
        elastic_log_username: Optional[str] = typer.Option(
            None,
            "--elastic-log-username",
            envvar="ELASTIC_LOG_USERNAME",
            help="Elasticsearch username (or set ELASTIC_LOG_USERNAME in .env)",
        ),
        elastic_log_password: Optional[str] = typer.Option(
            None,
            "--elastic-log-password",
            envvar="ELASTIC_LOG_PASSWORD",
            help="Elasticsearch password (or set ELASTIC_LOG_PASSWORD in .env)",
        ),
        kibana_url: Optional[str] = typer.Option(
            None,
            "--kibana-url",
            envvar="KIBANA_URL",
            help="Kibana, for the web console's log links (or set KIBANA_URL in .env)",
        ),
        api_token: Optional[str] = typer.Option(
            None,
            "--api-token",
            envvar="REFLOWFY_API_TOKEN",
            help=(
                "Bearer token the API and the manager require (or set REFLOWFY_API_TOKEN "
                "in .env). Sent on every deploy: a token set on the release by hand is "
                "reset by the next one"
            ),
        ),
        api_token_secret: Optional[str] = typer.Option(
            None,
            "--api-token-secret",
            envvar="REFLOWFY_API_TOKEN_SECRET",
            help="Name of an existing K8s secret holding the token under the key 'token'",
        ),
        env_from_secret: Optional[str] = typer.Option(
            None,
            "--env-from-secret",
            envvar="PIPELINE_ENV_SECRET",
            help=(
                "Name of an existing K8s secret whose keys become environment variables of "
                "every service: what your pipelines read, e.g. secret('ORDERS_DB_URL'). Make "
                "it with `kubectl create secret generic NAME -n NAMESPACE --from-env-file=.env.pipelines`"
            ),
        ),
    ) -> None:
        """
        Deploy to OpenShift or Kubernetes with Helm.

        --platform openshift (the default) also creates Routes with oc. --platform kubernetes is for
        Rancher or any other cluster: it uses the cluster kubectl is logged in to and needs no oc.

        Reads configuration from .env file if present. Command-line options override .env values.

        Every other setting of .env is sent too (LOG_LEVEL, KAFKA_SECURITY_PROTOCOL, ...),
        run history in ClickHouse and telemetry included (ANALYTICS_ENABLED, CLICKHOUSE_URL,
        TELEMETRY_ENABLED, ...). Your pipelines' own variables are not: see
        --env-from-secret.
        """
        from rich.panel import Panel

        namespace = namespace or "reflowfy"
        project = project or namespace
        kafka_topic = kafka_topic or "reflow.jobs"
        kafka_group_id = kafka_group_id or "reflowfy-workers"

        registry = require_registry(registry)

        if not kafka:
            console.print(
                "❌ Kafka is required. Set --kafka or KAFKA_BOOTSTRAP_SERVERS in .env", style="red"
            )
            raise typer.Exit(code=1)

        # Kafka SASL: when enabled and not using an existing secret, the chart needs a password
        if kafka_sasl and not kafka_existing_secret and not kafka_password:
            console.print(
                "❌ Kafka SASL is enabled but no password was provided. "
                "Set --kafka-password / KAFKA_SASL_PASSWORD, supply --kafka-existing-secret, "
                "or disable SASL with --no-kafka-sasl.",
                style="red",
            )
            raise typer.Exit(code=1)

        if platform is Platform.kubernetes and deploy_postgres and pg_route:
            console.print(
                "❌ --pg-route creates an OpenShift Route, which this platform does not have. Use "
                f"kubectl port-forward -n {namespace} svc/reflowfy-postgresql 5432:5432 instead, "
                "and leave out --pg-route / POSTGRES_ROUTE_ENABLED.",
                style="red",
            )
            raise typer.Exit(code=1)
        ingress = {
            "apiHost": api_host,
            "managerHost": manager_host,
            "className": ingress_class,
            "tlsSecret": ingress_tls_secret,
        }
        if platform is Platform.openshift and any(ingress.values()):
            console.print(
                "❌ --api-host, --manager-host, --ingress-class and --ingress-tls-secret configure "
                "an Ingress: add --platform kubernetes (or DEPLOY_PLATFORM=kubernetes in .env). On "
                "OpenShift the Routes get their hosts from the cluster.",
                style="red",
            )
            raise typer.Exit(code=1)
        if any(ingress.values()) and not (api_host or manager_host):
            console.print(
                "❌ An Ingress needs a host: add --api-host and/or --manager-host "
                "(or INGRESS_API_HOST / INGRESS_MANAGER_HOST in .env).",
                style="red",
            )
            raise typer.Exit(code=1)
        try:
            history = history_values()
        except ValueError as e:
            console.print(f"❌ {e}", style="red", markup=False)
            raise typer.Exit(code=1) from None

        image_tag = tag or getattr(reflowfy, "__version__", "latest")

        console.print(
            Panel(
                f"🚀 Deploying Reflowfy (tag: {image_tag}) to namespace: [bold cyan]{namespace}[/bold cyan]"
            )
        )

        try:
            chart_path = get_helm_chart_path()
            console.print(f"📦 Using Helm chart at: {chart_path}", style="dim")
        except FileNotFoundError as e:
            console.print(f"❌ {e}", style="red")
            raise typer.Exit(code=1)

        # Construct Helm command
        cmd = [
            "helm",
            "upgrade",
            "--install",
            RELEASE,
            str(chart_path),
            "--namespace",
            namespace,
            "--set",
            f"api.image.repository={image_repository(registry, project, 'api')}",
            "--set",
            f"reflowManager.image.repository={image_repository(registry, project, 'reflow-manager')}",
            "--set",
            f"worker.image.repository={image_repository(registry, project, 'worker')}",
            "--set",
            f"api.image.tag={image_tag}",
            "--set",
            f"reflowManager.image.tag={image_tag}",
            "--set",
            f"worker.image.tag={image_tag}",
            "--set",
            "api.image.pullPolicy=Always",
            "--set",
            "reflowManager.image.pullPolicy=Always",
            "--set",
            "worker.image.pullPolicy=Always",
            # Fresh timestamp on every deploy mutates the pod template so K8s rolls
            # the deployments even when the image tag is unchanged (pulls latest image).
            "--set",
            f"deployTimestamp={datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')}",
            "--set",
            "kafka.external.bootstrapServers=" + kafka.replace(",", "\\,"),
            "--set",
            f"kafka.topic={kafka_topic}",
            "--set",
            f"kafka.groupId={kafka_group_id}",
            "--set",
            f"kafka.sasl.enabled={'true' if kafka_sasl else 'false'}",
            "--set",
            f"busybox.image={busybox_image}",
            "--set",
            "api.service.type=ClusterIP",
            "--set",
            "reflowManager.service.type=ClusterIP",
        ]

        if platform is Platform.kubernetes:
            # OpenShift gives every pod an fsGroup; elsewhere the volume stays root's and
            # PostgreSQL, which is not root, cannot create its data directory.
            cmd.extend(["--set", "postgresql.primary.podSecurityContext.enabled=true"])
            for key, value in ingress.items():
                if value:
                    cmd.extend(["--set", f"ingress.{key}={value}"])

        # Image pull secret
        if image_pull_secret:
            cmd.extend(["--set", f"global.imagePullSecrets[0].name={image_pull_secret}"])

        # Kafka SASL credentials
        if kafka_sasl:
            if kafka_username:
                cmd.extend(["--set", f"kafka.sasl.username={kafka_username}"])
            if kafka_existing_secret:
                cmd.extend(["--set", f"kafka.sasl.existingSecret={kafka_existing_secret}"])
            elif kafka_password:
                cmd.extend(["--set", f"kafka.sasl.password={kafka_password}"])

        # PostgreSQL configuration
        if deploy_postgres:
            cmd.extend(["--set", "postgresql.enabled=true"])
            if postgres_image:
                # Parse image string into repo and tag
                if ":" in postgres_image:
                    repo, tag = postgres_image.rsplit(":", 1)
                else:
                    repo, tag = (
                        postgres_image,
                        "latest",
                    )  # or None/empty if we want to rely on chart default, but chart default is usually set in values.yaml

                cmd.extend(["--set", f"postgresql.image.repository={repo}"])
                cmd.extend(["--set", f"postgresql.image.tag={tag}"])

                # If a custom repository is provided, clear the registry to prevent prepending specific defaults
                cmd.extend(["--set", "postgresql.image.registry="])
                # Air-gapped: the TLS copy-certs init container defaults to
                # bitnami/os-shell on Docker Hub. It only needs sh/cp/chmod, which the
                # postgres image has, so reuse that image instead of pulling another.
                cmd.extend(["--set", f"postgresql.volumePermissions.image.repository={repo}"])
                cmd.extend(["--set", f"postgresql.volumePermissions.image.tag={tag}"])
                cmd.extend(["--set", "postgresql.volumePermissions.image.registry="])
                # Enable insecure images to bypass Bitnami's check for unrecognized images
                cmd.extend(["--set", "global.security.allowInsecureImages=true"])

            # Both the reflowfy user and the postgres superuser default to
            # 'reflowfy' in values.yaml. A Route exposes the whole server, so
            # set them together - otherwise closing one leaves the other open.
            if postgres_password:
                cmd.extend(["--set", f"postgresql.auth.password={postgres_password}"])
                cmd.extend(["--set", f"postgresql.auth.postgresPassword={postgres_password}"])

            # Passthrough Route so external clients (desktop pgAdmin, psql) can
            # reach Postgres. The chart refuses to render this with the default
            # password - it would publish the DB on the public apps domain.
            if pg_route:
                if not postgres_password:
                    console.print(
                        "❌ --pg-route requires --postgres-password (or POSTGRES_PASSWORD in .env): "
                        "the Route publishes PostgreSQL on the cluster's public apps domain, and the "
                        "chart default password is committed to the repo.",
                        style="red",
                    )
                    raise typer.Exit(code=1)
                console.print("🐘 Exposing PostgreSQL via a passthrough Route", style="blue")
                cmd.extend(["--set", "postgresql.route.enabled=true"])
                # The passthrough Route needs a TLS-speaking server. TLS is off by
                # default so the Postgres pod has no copy-certs init container; turn
                # it on only here.
                cmd.extend(["--set", "postgresql.tls.enabled=true"])
        else:
            db_url = os.getenv("DATABASE_URL")
            if not db_url:
                console.print(
                    "❌ DATABASE_URL is required when DEPLOY_POSTGRES is false.", style="red"
                )
                raise typer.Exit(code=1)

            try:
                url = urlparse(db_url)
                console.print(
                    f"🔗 Configuring external PostgreSQL: {url.hostname}:{url.port or 5432}",
                    style="blue",
                )
                cmd.extend(
                    [
                        "--set",
                        "postgresql.enabled=false",
                        "--set",
                        f"postgresql.external.host={url.hostname}",
                        "--set",
                        f"postgresql.external.port={url.port or 5432}",
                        "--set",
                        f"postgresql.external.database={url.path.lstrip('/')}",
                        "--set",
                        f"postgresql.external.username={url.username}",
                        "--set",
                        f"postgresql.external.password={url.password or ''}",
                    ]
                )
            except Exception as e:
                console.print(f"❌ Failed to parse DATABASE_URL: {e}", style="red")
                raise typer.Exit(code=1)

        # KEDA configuration
        if keda:
            cmd.extend(
                [
                    "--set",
                    "worker.keda.enabled=true",
                    "--set",
                    f"worker.keda.minReplicaCount={keda_min}",
                    "--set",
                    f"worker.keda.maxReplicaCount={keda_max}",
                    "--set",
                    f"worker.keda.lagThreshold={keda_lag_threshold}",
                ]
            )
        else:
            cmd.extend(
                [
                    "--set",
                    "worker.keda.enabled=false",
                    "--set",
                    f"worker.replicaCount={workers}",
                ]
            )

        # Observability — forward log-shipping config from .env so prod ships to
        # Elasticsearch. Without these the chart falls back to values.yaml defaults.
        if log_destination:
            cmd.extend(["--set", f"observability.logDestination={log_destination}"])
        if elastic_log_url:
            cmd.extend(["--set", f"observability.elasticLog.url={elastic_log_url}"])
        if elastic_log_username:
            cmd.extend(["--set", f"observability.elasticLog.username={elastic_log_username}"])
        if elastic_log_password:
            cmd.extend(["--set", f"observability.elasticLog.password={elastic_log_password}"])

        if kibana_url and kibana_url.strip():
            cmd.extend(_set_pair("observability.kibanaUrl", kibana_url.strip()))

        # Helm starts from the chart's defaults on every deploy, so what is not sent here
        # is reset: a history turned on by hand was off after the next deploy.
        settings = {**chart_values("telemetry.enabled" in history), **history}
        for key, value in settings.items():
            cmd.extend(_set_pair(key, value))
        for note in history_notes(history):
            console.print(note, style="yellow" if note.startswith("⚠️") else "blue", markup=False)

        if env_from_secret:
            cmd.extend(["--set", f"extraEnvFrom[0].secretRef.name={env_from_secret}"])
        own = pipelines_env_note(Path("."), env_from_secret)
        if own:
            console.print(own, style="yellow" if own.startswith("⚠️") else "blue", markup=False)

        # The token is a chart value: without one here, the release's token (if any)
        # was dropped and both Routes below answered anyone.
        if api_token_secret:
            cmd.extend(["--set", f"auth.existingSecret={api_token_secret}"])
        elif api_token and api_token.strip():
            cmd.extend(["--set", f"auth.apiToken={api_token.strip()}"])
        else:
            exposure = "is reachable by every pod in the cluster"
            if platform is Platform.openshift:
                exposure = "exposes both as OpenShift Routes"
            elif api_host or manager_host:
                exposure = f"exposes {' and '.join(filter(None, (api_host, manager_host)))}"
            console.print(
                "⚠️  No API token (--api-token / REFLOWFY_API_TOKEN, or --api-token-secret): "
                f"the API and the manager accept every request, and this deploy {exposure}.",
                style="yellow",
            )

        cmd, secret_values = split_secrets(cmd)
        console.print("\n📋 [bold]Helm Command:[/bold]")
        shown = cmd + (["-f", "<secret values file>"] if secret_values else [])
        console.print(" \\\n  ".join(_masked(shown)), style="cyan")

        require_tool("helm", "deploy the charts")
        console.print("\n🔧 Running Helm upgrade...", style="yellow")
        secrets_file: Optional[str] = None
        try:
            if secret_values:
                # mkstemp creates the file 0600; JSON is YAML, which helm reads.
                fd, secrets_file = tempfile.mkstemp(prefix="reflowfy-secrets-", suffix=".json")
                with os.fdopen(fd, "w") as handle:
                    json.dump(secret_values, handle)
                cmd = cmd + ["-f", secrets_file]
            subprocess.run(cmd, check=True)
            console.print("✅ Helm upgrade successful", style="green")
        except subprocess.CalledProcessError:
            console.print("❌ Deployment failed", style="red")
            raise typer.Exit(code=1)
        finally:
            if secrets_file is not None:
                os.unlink(secrets_file)

        if platform is Platform.openshift:
            create_routes(namespace)

        console.print(
            Panel(
                f"""
🎉 Deployment Complete!

{next_steps(platform, namespace, api_host, manager_host)}
""",
                style="bold green",
            )
        )
