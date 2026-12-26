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
from typing import Dict, List, Optional, Tuple
from urllib.parse import urlparse

import reflowfy
from reflowfy.cli.deploy_values import (
    CHART_VALUES,
    chart_values,
    pipelines_env_note,
    values_file_note,
)
from reflowfy.cli.helm_values import HelmValues, env_source, fail, hide_secrets, storage_bytes
from reflowfy.cli.history_values import history_notes, history_values, is_on
from reflowfy.cli.utils import ask_cluster, console, get_helm_chart_path, require_tool
from reflowfy.cli.project import RELEASE, image_repository, require_registry


class Platform(str, Enum):
    """Where the release runs: decides how the services are reached from outside."""

    openshift = "openshift"  # Routes, created with `oc`
    kubernetes = "kubernetes"  # Rancher (RKE2, K3s) or any other cluster: an Ingress


def existing_database_disk(namespace: str) -> Optional[Tuple[str, str]]:
    """The disk size and storage class the release's PostgreSQL was created with; None when it
    has none yet.

    Kubernetes refuses to change either on an existing StatefulSet, so a new default in the chart
    (1Gi until 1.1.16, 10Gi since) made the upgrade fail half way. Read from the cluster, not
    from Helm: after such a failure Helm's last release names the size that was refused.
    """
    spec = ".spec.volumeClaimTemplates[0].spec"
    console.print("🔎 Looking for an existing database...", style="dim")
    answer, problem = ask_cluster(
        ["get", "statefulset", f"{RELEASE}-postgresql", "-n", namespace, "--ignore-not-found"]
        + ["-o", f"jsonpath={{{spec}.resources.requests.storage}} {{{spec}.storageClassName}}"]
    )
    if answer == "":
        return None
    if answer is not None:
        size, _, storage_class = answer.partition(" ")
        if storage_bytes(size) is not None and re.fullmatch(r"[a-z0-9.-]*", storage_class):
            return size, storage_class
        problem = f"unexpected answer: {answer[:80]}"
    console.print(
        f"⚠️  Could not check for an existing database ({problem}). If this release has one with "
        "another disk size than the chart's, the upgrade fails half way.",
        style="yellow",
        markup=False,
    )
    return None


def keep_database_disk(values: HelmValues, namespace: str) -> None:
    """Send the existing database's disk settings, or exit 1 before anything changes when the
    project asks for others."""
    disk = existing_database_disk(namespace)
    if disk is None:
        return
    size, storage_class = disk
    prefix = "postgresql.primary.persistence"
    if values.get(f"{prefix}.existingClaim") or not values.is_on(f"{prefix}.enabled", True):
        fail(
            f"The database has a disk of its own ({size}), and Kubernetes cannot take it away. "
            f"Remove {prefix}.enabled and {prefix}.existingClaim, or move the data to a new "
            "database."
        )
    for key in (
        "postgresql.nameOverride",
        "postgresql.fullnameOverride",
        "global.postgresql.fullnameOverride",
        "postgresql.architecture",
    ):
        if values.get(key) not in (None, "", "standalone"):
            fail(
                f"{key} would replace the existing database with an empty one. Remove "
                "it, or move the data to a new database."
            )
    # In the chart's order; its last choice matters only for a disk without a class.
    asked_class = values.get("global.storageClass") or values.get(f"{prefix}.storageClass")
    if not storage_class:
        asked_class = asked_class or values.get("global.defaultStorageClass")
    if asked_class and asked_class not in (storage_class, "" if storage_class else "-"):
        fail(
            f"The database's disk is on storage class {storage_class or '(none)'}, and Kubernetes "
            f"cannot move it to {asked_class}. Remove that storageClass from your settings, or "
            "move the data to a new database."
        )
    asked = str(values.get(f"{prefix}.size") or size)
    wanted, has = storage_bytes(asked), storage_bytes(size)
    if wanted is None or has is None:
        fail(f"{prefix}.size: {asked} is not a disk size such as 10Gi.")
    elif wanted < has:
        fail(
            f"The database's disk is {size} and cannot shrink to {asked}. Set {prefix}.size to "
            f"{size}, or remove it to keep the disk as it is."
        )
    elif wanted > has:
        request = json.dumps({"spec": {"resources": {"requests": {"storage": asked}}}})
        fail(
            f"The database's disk is {size}. Helm cannot grow it to {asked}: do it once by hand, "
            "if its storage class allows it, then deploy again. The database keeps running.\n"
            f"   kubectl patch pvc data-{RELEASE}-postgresql-0 -n {namespace} -p '{request}'\n"
            f"   kubectl delete statefulset {RELEASE}-postgresql -n {namespace} --cascade=orphan\n"
            f"To keep the disk as it is, set {prefix}.size to {size} or remove it."
        )
    console.print(f"💾 Keeping the database's {size} disk", style="blue")
    # Also over a blank one in a file, which would give the chart's default.
    values.keep(f"{prefix}.size", size, "the existing database")
    if storage_class:
        values.keep(f"{prefix}.storageClass", storage_class, "the existing database")


def put_history(values: HelmValues) -> bool:
    """Send the run history settings of .env when the release has history on, whoever turned it
    on, and say what the release will do. Returns whether it runs a telemetry collector."""
    source = "the run history settings of .env"
    asked = is_on("ANALYTICS_ENABLED")
    on = values.is_on("analytics.enabled", asked)
    # Turned off in deploy/values.yaml, .env's history takes its telemetry along.
    telemetry = values.is_on("telemetry.enabled", is_on("TELEMETRY_ENABLED") and (on or not asked))
    if telemetry and not on:
        fail(
            "TELEMETRY_ENABLED needs ANALYTICS_ENABLED (telemetry.enabled needs "
            "analytics.enabled): the spans go to the same ClickHouse"
        )
    used: Dict[str, str] = {}
    if on:
        try:
            history = history_values(telemetry, str(values.get("clickhouse.endpoint") or ""))
        except ValueError as error:
            fail(str(error))
        for key in ("clickhouse.endpoint", "clickhouse.users.writer", "clickhouse.caSecret"):
            used[key] = str(values.get(key, history.get(key)) or "")
        used.update({"telemetry.enabled": "true"} if telemetry else {})
        for key, secret in (
            ("clickhouse.writerPassword", "clickhouse.existingSecret"),
            ("telemetry.token", "telemetry.existingSecret"),
        ):
            values.put_credential(
                key, history.pop(key, None), None, secret, history.pop(secret, None), source=source
            )
        for key, value in history.items():
            values.put(key, value, source=source)
    for note in history_notes(used):
        console.print(note, style="yellow" if note.startswith("⚠️") else "blue", markup=False)
    return telemetry


def show_plan(values: HelmValues, command: List[str]) -> None:
    """`--dry-run`: the settings sent and where each comes from, then what Helm would install."""
    console.print("\n📋 [bold]Settings of this deploy:[/bold]")
    for line in values.report():
        console.print(f"  {line}", markup=False, highlight=False, soft_wrap=True)
    rendered = subprocess.run(command, capture_output=True, text=True)
    if rendered.returncode != 0:
        fail(f"Helm could not render the chart:\n{rendered.stderr.strip()}")
    console.print("\n📦 [bold]What would be installed:[/bold]")
    # Not through the console: it would wrap the YAML.
    typer.echo(hide_secrets(rendered.stdout))
    console.print("✅ Dry run: nothing was changed", style="green")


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
    platform: Platform,
    namespace: str,
    api_host: Optional[str],
    manager_host: Optional[str],
    tls: bool,
) -> str:
    """The commands the final panel shows, for the client the platform's users have."""
    if platform is Platform.openshift:
        return f"""📋 Check status:
   oc get pods -n {namespace}
   oc get routes -n {namespace}

📊 KEDA status (if enabled):
   oc get scaledobject -n {namespace}"""
    ingress = f"\n   kubectl get ingress -n {namespace}" if api_host or manager_host else ""
    scheme = "https" if tls else "http"
    api = f"kubectl port-forward -n {namespace} svc/reflowfy-api 8000:8000"
    if api_host:
        api = f"{scheme}://{api_host}"
    manager = f"kubectl port-forward -n {namespace} svc/reflowfy-reflow-manager 8001:8001"
    if manager_host:
        manager = f"{scheme}://{manager_host}"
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
        ctx: typer.Context,
        values_files: List[Path] = typer.Option(
            [],
            "--values",
            "-f",
            help=(
                "A file of chart settings, read after deploy/values.yaml, which is always read "
                "when the project has it (repeatable; the last one wins)"
            ),
        ),
        set_options: List[str] = typer.Option(
            [],
            "--set",
            help="One chart setting, e.g. --set worker.resources.limits.memory=4Gi; beats everything else (repeatable)",
        ),
        dry_run: bool = typer.Option(
            False,
            "--dry-run",
            help="Show every setting, where it comes from and what would be installed; change nothing",
        ),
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

        Any setting of the chart can go in deploy/values.yaml. It beats .env; an option typed here
        beats both, and --set beats everything.

        Every other setting of .env is sent too (LOG_LEVEL, KAFKA_SECURITY_PROTOCOL, ...),
        run history in ClickHouse and telemetry included (ANALYTICS_ENABLED, CLICKHOUSE_URL,
        TELEMETRY_ENABLED, ...). Your pipelines' own variables are not: see
        --env-from-secret.
        """
        from rich.panel import Panel

        namespace = namespace or "reflowfy"
        names_images = ["registry", "project"] if project else ["registry", "namespace"]
        project = project or namespace
        kafka_topic = kafka_topic or "reflow.jobs"
        kafka_group_id = kafka_group_id or "reflowfy-workers"

        registry = require_registry(registry)
        try:
            chart_path = get_helm_chart_path()
        except FileNotFoundError as e:
            console.print(f"❌ {e}", style="red")
            raise typer.Exit(code=1)
        values = HelmValues(ctx, values_files, set_options, chart_path)

        if not values.get("kafka.external.bootstrapServers", kafka, "kafka"):
            console.print(
                "❌ Kafka is required. Set --kafka or KAFKA_BOOTSTRAP_SERVERS in .env", style="red"
            )
            raise typer.Exit(code=1)

        # Kafka SASL: when enabled and not using an existing secret, the chart needs a password
        kafka_sasl = values.flag("kafka.sasl.enabled", kafka_sasl, "kafka_sasl")
        if (
            kafka_sasl
            and not values.get(
                "kafka.sasl.existingSecret", kafka_existing_secret, "kafka_existing_secret"
            )
            and not values.get("kafka.sasl.password", kafka_password, "kafka_password")
        ):
            console.print(
                "❌ Kafka SASL is enabled but no password was provided. "
                "Set --kafka-password / KAFKA_SASL_PASSWORD, supply --kafka-existing-secret, "
                "or disable SASL with --no-kafka-sasl.",
                style="red",
            )
            raise typer.Exit(code=1)

        deploy_postgres = values.flag("postgresql.enabled", deploy_postgres, "deploy_postgres")
        pg_route = values.is_on("postgresql.route.enabled", pg_route, "pg_route")
        if platform is Platform.kubernetes and deploy_postgres and pg_route:
            console.print(
                "❌ --pg-route creates an OpenShift Route, which this platform does not have. Use "
                f"kubectl port-forward -n {namespace} svc/reflowfy-postgresql 5432:5432 instead, "
                "and leave out --pg-route / POSTGRES_ROUTE_ENABLED / postgresql.route.enabled.",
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
        api_host = values.get("ingress.apiHost", api_host, "api_host")
        manager_host = values.get("ingress.managerHost", manager_host, "manager_host")
        tls_secret = values.get("ingress.tlsSecret", ingress_tls_secret, "ingress_tls_secret")
        if any(ingress.values()) and not (api_host or manager_host):
            console.print(
                "❌ An Ingress needs a host: add --api-host and/or --manager-host "
                "(or INGRESS_API_HOST / INGRESS_MANAGER_HOST in .env).",
                style="red",
            )
            raise typer.Exit(code=1)
        image_tag = tag or getattr(reflowfy, "__version__", "latest")

        console.print(
            Panel(
                f"🚀 Deploying Reflowfy (tag: {image_tag}) to namespace: [bold cyan]{namespace}[/bold cyan]"
            )
        )

        console.print(f"📦 Using Helm chart at: {chart_path}", style="dim")

        typed = [name for name in names_images if values.typed(name)]
        images_from = typed[0] if typed else "registry"
        for service, key in (
            ("api", "api"),
            ("reflow-manager", "reflowManager"),
            ("worker", "worker"),
        ):
            repository = image_repository(registry, project, service)
            values.put(f"{key}.image.repository", repository, images_from)
            values.put(f"{key}.image.tag", image_tag, "tag")
            values.put(f"{key}.image.pullPolicy", "Always")
        # Fresh timestamp on every deploy mutates the pod template so K8s rolls
        # the deployments even when the image tag is unchanged (pulls latest image).
        values.put("deployTimestamp", datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"))
        if kafka:
            values.put("kafka.external.bootstrapServers", kafka, "kafka")
        values.put("kafka.topic", kafka_topic, "kafka_topic")
        values.put("kafka.groupId", kafka_group_id, "kafka_group_id")
        values.put("busybox.image", busybox_image, "busybox_image")
        values.put("api.service.type", "ClusterIP")
        values.put("reflowManager.service.type", "ClusterIP")

        if platform is Platform.kubernetes:
            # OpenShift gives every pod an fsGroup; elsewhere the volume stays root's and
            # PostgreSQL, which is not root, cannot create its data directory.
            values.put("postgresql.primary.podSecurityContext.enabled", "true")
            for key, value, option in (
                ("apiHost", ingress["apiHost"], "api_host"),
                ("managerHost", ingress["managerHost"], "manager_host"),
                ("className", ingress["className"], "ingress_class"),
                ("tlsSecret", ingress["tlsSecret"], "ingress_tls_secret"),
            ):
                if value:
                    values.put(f"ingress.{key}", value, option)

        # Image pull secret
        if image_pull_secret:
            values.put("global.imagePullSecrets[0].name", image_pull_secret, "image_pull_secret")

        # Kafka SASL credentials
        if kafka_sasl:
            if kafka_username:
                values.put("kafka.sasl.username", kafka_username, "kafka_username")
            values.put_credential(
                "kafka.sasl.password",
                kafka_password,
                "kafka_password",
                "kafka.sasl.existingSecret",
                kafka_existing_secret,
                "kafka_existing_secret",
            )

        # PostgreSQL configuration
        if deploy_postgres:
            if postgres_image:
                repo, _, pg_tag = postgres_image.partition(":")
                if ":" in postgres_image:
                    repo, pg_tag = postgres_image.rsplit(":", 1)
                # Air-gapped: the TLS copy-certs init container defaults to
                # bitnami/os-shell on Docker Hub. It only needs sh/cp/chmod, which the
                # postgres image has, so reuse that image instead of pulling another.
                for image in ("postgresql.image", "postgresql.volumePermissions.image"):
                    values.put(f"{image}.repository", repo, "postgres_image")
                    values.put(f"{image}.tag", pg_tag or "latest", "postgres_image")
                    # Else the chart puts its own registry in front of the custom repository
                    values.put(f"{image}.registry", "", "postgres_image")
                # Enable insecure images to bypass Bitnami's check for unrecognized images
                values.put("global.security.allowInsecureImages", "true", "postgres_image")

            # Both the reflowfy user and the postgres superuser default to
            # 'reflowfy' in values.yaml. A Route exposes the whole server, so
            # set them together - otherwise closing one leaves the other open.
            # One Secret of the user's holds both, so it is used for both or for neither.
            auth = "postgresql.auth"
            values.put_credential(
                f"{auth}.password",
                postgres_password,
                "postgres_password",
                f"{auth}.existingSecret",
            )
            password = values.get(f"{auth}.password", postgres_password, "postgres_password")
            if password and not values.sets(f"{auth}.existingSecret"):
                values.put(
                    f"{auth}.postgresPassword",
                    password,
                    "postgres_password" if postgres_password else None,
                )

            # Passthrough Route so external clients (desktop pgAdmin, psql) can
            # reach Postgres. The chart refuses to render this with the default
            # password - it would publish the DB on the public apps domain.
            if pg_route:
                if not (password or values.sets(f"{auth}.existingSecret")):
                    console.print(
                        "❌ --pg-route requires --postgres-password (or POSTGRES_PASSWORD in .env): "
                        "the Route publishes PostgreSQL on the cluster's public apps domain, and the "
                        "chart default password is committed to the repo.",
                        style="red",
                    )
                    raise typer.Exit(code=1)
                console.print("🐘 Exposing PostgreSQL via a passthrough Route", style="blue")
                values.put("postgresql.route.enabled", "true", "pg_route")
                # The passthrough Route needs a TLS-speaking server. TLS is off by
                # default so the Postgres pod has no copy-certs init container; turn
                # it on only here.
                values.put("postgresql.tls.enabled", "true", "pg_route")

            keep_database_disk(values, namespace)
        else:
            db_url = os.getenv("DATABASE_URL")
            if not db_url and not values.get("postgresql.external.host"):
                console.print(
                    "❌ DATABASE_URL is required when DEPLOY_POSTGRES is false.", style="red"
                )
                raise typer.Exit(code=1)

            try:
                url = urlparse(db_url or "")
                external = {
                    "host": url.hostname,
                    "port": url.port or 5432,
                    "database": url.path.lstrip("/"),
                    "username": url.username,
                    "options": url.query,
                    "password": url.password or "",
                }
                if db_url and not (url.hostname and url.username):
                    raise ValueError("no host or user")
            except ValueError:
                # Not what the error says: it can quote a part of the password.
                fail(
                    "Failed to parse DATABASE_URL. It looks like postgresql://user:password@host:"
                    "5432/database, with a special character in the password written as %XX "
                    "(/ is %2F)."
                )
            if re.search(r"(^|&)(ssl)?password=", url.query, re.IGNORECASE):
                fail(
                    "DATABASE_URL has a password after the ?. Write it as "
                    "postgresql://user:password@host, which deploy keeps in a Secret."
                )
            if db_url:
                source = env_source("DATABASE_URL")
                password = str(external.pop("password"))
                for key, part in external.items():
                    values.put(f"postgresql.external.{key}", part, source=source)
                if not values.put_credential(
                    "postgresql.external.password",
                    password,
                    None,
                    "postgresql.external.existingSecret",
                    source=source,
                ):
                    values.put("postgresql.external.password", "", source=source)
            host = values.get("postgresql.external.host", external["host"])
            port = values.get("postgresql.external.port", external["port"])
            console.print(f"🔗 Configuring external PostgreSQL: {host}:{port}", style="blue")

        # KEDA configuration
        keda = values.flag("worker.keda.enabled", keda, "keda")
        if keda:
            values.put("worker.keda.minReplicaCount", keda_min, "keda_min")
            values.put("worker.keda.maxReplicaCount", keda_max, "keda_max")
            values.put("worker.keda.lagThreshold", keda_lag_threshold, "keda_lag_threshold")
        else:
            values.put("worker.replicaCount", workers, "workers")

        # Observability — forward log-shipping config from .env so prod ships to
        # Elasticsearch. Without these the chart falls back to values.yaml defaults.
        for key, value, option in (
            ("logDestination", log_destination, "log_destination"),
            ("elasticLog.url", elastic_log_url, "elastic_log_url"),
            ("elasticLog.username", elastic_log_username, "elastic_log_username"),
            ("kibanaUrl", (kibana_url or "").strip(), "kibana_url"),
        ):
            if value:
                values.put(f"observability.{key}", value, option)
        values.put_credential(
            "observability.elasticLog.password",
            elastic_log_password,
            "elastic_log_password",
            "observability.elasticLog.existingSecret",
        )

        # Helm starts from the chart's defaults on every deploy, so what is not sent here
        # is reset: a history turned on by hand was off after the next deploy.
        telemetry = put_history(values)
        names = {key: name for name, key in CHART_VALUES.items()}
        for key, value in chart_values(telemetry).items():
            values.put(key, value, source=env_source(names[key]))

        if env_from_secret:
            # A typed one is added to the project's own list, not merged into its first item.
            index = values.length("extraEnvFrom") if values.typed("env_from_secret") else 0
            values.put(f"extraEnvFrom[{index}].secretRef.name", env_from_secret, "env_from_secret")
        for note in (
            pipelines_env_note(Path("."), *values.pipeline_env()),
            values_file_note(Path("."), values.sets),
        ):
            if note:
                style = "yellow" if note.startswith("⚠️") else "blue"
                console.print(note, style=style, markup=False)

        # The token is a chart value: without one here, the release's token (if any)
        # was dropped and both Routes below answered anyone.
        if not values.put_credential(
            "auth.apiToken",
            (api_token or "").strip(),
            "api_token",
            "auth.existingSecret",
            api_token_secret,
            "api_token_secret",
        ):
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

        args, secret_values = values.helm_args()
        verb = ["template"] if dry_run else ["upgrade", "--install"]
        cmd = ["helm", *verb, RELEASE, str(chart_path), "--namespace", namespace, *args]
        if not dry_run:
            console.print("\n📋 [bold]Helm Command:[/bold]")
            shown = cmd + (["-f", "<secret values file>"] if secret_values else [])
            console.print(" \\\n  ".join(shown), style="cyan")

        require_tool("helm", "deploy the charts")
        if not dry_run:
            console.print("\n🔧 Running Helm upgrade...", style="yellow")
        secrets_file: Optional[str] = None
        try:
            if secret_values:
                # mkstemp creates the file 0600; JSON is YAML, which helm reads.
                fd, secrets_file = tempfile.mkstemp(prefix="reflowfy-secrets-", suffix=".json")
                with os.fdopen(fd, "w") as handle:
                    json.dump(secret_values, handle)
                cmd = cmd + ["-f", secrets_file]
            if dry_run:
                show_plan(values, cmd)
                return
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

{next_steps(platform, namespace, api_host, manager_host, tls=bool(tls_secret))}
""",
                style="bold green",
            )
        )
