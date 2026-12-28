"""Where each variable that Reflowfy reads goes when a project is deployed, and which variables
of the project are the user's own (their pipelines read them).

Helm starts from the chart's defaults on every deploy, so a setting that is only in ``.env``
is one the cluster never sees: each name of the framework is in one of the tables here, or
`reflowfy deploy` says that it is not sent (test_cli_deploy_values.py compares them with the
chart, ``.env.template`` and the options).
"""

import os
import re
from pathlib import Path
from typing import AbstractSet, Callable, Dict, FrozenSet, List, Optional, Set, Tuple

from dotenv import dotenv_values, load_dotenv

from reflowfy.cli.project import project_file, template_path

#: The variables the user's pipelines read (``secret("ORDERS_DB_URL")``): the CLI, docker
#: compose and, as a Secret made from it, the cluster's pods get the same file.
PIPELINES_ENV = ".env.pipelines"
_COMPOSE_FILE = "docker-compose.yml"

#: Variable of an option of `deploy` -> the chart value it sets.
OPTIONS: Dict[str, str] = {
    "INGRESS_API_HOST": "ingress.apiHost",
    "INGRESS_MANAGER_HOST": "ingress.managerHost",
    "INGRESS_CLASS": "ingress.className",
    "INGRESS_TLS_SECRET": "ingress.tlsSecret",
    "KAFKA_BOOTSTRAP_SERVERS": "kafka.external.bootstrapServers",
    "KAFKA_TOPIC": "kafka.topic",
    "KAFKA_GROUP_ID": "kafka.groupId",
    "KAFKA_SASL_ENABLED": "kafka.sasl.enabled",
    "KAFKA_SASL_USERNAME": "kafka.sasl.username",
    "KAFKA_SASL_PASSWORD": "kafka.sasl.password",
    "KAFKA_SASL_EXISTING_SECRET": "kafka.sasl.existingSecret",
    "BUSYBOX_IMAGE": "busybox.image",
    "IMAGE_PULL_SECRET": "global.imagePullSecrets[0].name",
    "DEPLOY_POSTGRES": "postgresql.enabled",
    "POSTGRES_ROUTE_ENABLED": "postgresql.route.enabled",
    "POSTGRES_PASSWORD": "postgresql.auth.password",
    "KEDA_ENABLED": "worker.keda.enabled",
    "KEDA_MIN_REPLICAS": "worker.keda.minReplicaCount",
    "KEDA_MAX_REPLICAS": "worker.keda.maxReplicaCount",
    "KEDA_LAG_THRESHOLD": "worker.keda.lagThreshold",
    "WORKERS": "worker.replicaCount",
    "LOG_DESTINATION": "observability.logDestination",
    "ELASTIC_LOG_URL": "observability.elasticLog.url",
    "ELASTIC_LOG_USERNAME": "observability.elasticLog.username",
    "ELASTIC_LOG_PASSWORD": "observability.elasticLog.password",
    "KIBANA_URL": "observability.kibanaUrl",
    "REFLOWFY_API_TOKEN": "auth.apiToken",
    "REFLOWFY_API_TOKEN_SECRET": "auth.existingSecret",
}

#: Read by `deploy` for something else than one chart value: where to deploy, or several values.
DEPLOY_ONLY: FrozenSet[str] = frozenset(
    {
        "DEPLOY_PLATFORM",
        "NAMESPACE",
        "REGISTRY",
        "PROJECT",
        "IMAGE_TAG",
        "POSTGRES_IMAGE",
        "DATABASE_URL",
        "PIPELINE_ENV_SECRET",
    }
)

#: Variable -> the chart value it sets, sent as set; the chart has the defaults.
CHART_VALUES: Dict[str, str] = {
    "KAFKA_SECURITY_PROTOCOL": "kafka.sasl.securityProtocol",
    "KAFKA_SASL_MECHANISM": "kafka.sasl.mechanism",
    "ENVIRONMENT": "observability.environment",
    "LOG_LEVEL": "observability.logLevel",
    "LOG_JSON": "observability.logJson",
    "ELASTIC_LOG_INDEX": "observability.elasticLog.index",
    "ELASTIC_LOG_VERIFY_CERTS": "observability.elasticLog.verifyCerts",
    "ELASTIC_LOG_CA_CERTS": "observability.elasticLog.caCerts",
    "ELASTIC_LOG_FLUSH_DOCS": "observability.elasticLog.flushDocs",
    "ELASTIC_LOG_FLUSH_SECONDS": "observability.elasticLog.flushSeconds",
    "ELASTIC_LOG_QUEUE_MAX": "observability.elasticLog.queueMax",
    "OTEL_EXPORTER_OTLP_ENDPOINT": "observability.otel.endpoint",
    "OTEL_TRACES_SAMPLER_ARG": "observability.otel.tracesSamplerArg",
    "REFLOWFY_TRACE_SAMPLE_RATIO": "observability.otel.jobs.sampleRatio",
    "REFLOWFY_TRACE_KEEP_ERRORS": "observability.otel.jobs.keepErrors",
    "REFLOWFY_TRACE_SLOW_JOB_SECONDS": "observability.otel.jobs.slowJobSeconds",
    "REFLOWFY_TRACE_STEPS": "observability.otel.jobs.steps",
    "REFLOWFY_TRACE_MAX_BUFFERED_SPANS": "observability.otel.jobs.maxBufferedSpans",
    "JOB_TIMEOUT_SECONDS": "worker.jobTimeoutSeconds",
    "REFLOWFY_PARK_CHUNKS": "worker.parkChunks",
}

#: Run history and telemetry: sent by ``history_values`` when the release has them on.
HISTORY_VALUES: Dict[str, str] = {
    "ANALYTICS_ENABLED": "analytics.enabled",
    "ANALYTICS_RETENTION_DAYS": "analytics.retentionDays",
    "ANALYTICS_TRACEBACK_MAX_CHARS": "analytics.tracebackMaxChars",
    "ANALYTICS_SYNC_INTERVAL_SECONDS": "analytics.syncIntervalSeconds",
    "ANALYTICS_SYNC_BATCH": "analytics.syncBatch",
    "ANALYTICS_SYNC_OVERLAP_SECONDS": "analytics.syncOverlapSeconds",
    "ANALYTICS_SYNC_LEASE_SECONDS": "analytics.syncLeaseSeconds",
    "ANALYTICS_MAX_HOLD_HOURS": "analytics.maxHoldHours",
    "ANALYTICS_MAX_RANGE_DAYS": "analytics.maxRangeDays",
    "ANALYTICS_QUERY_TIMEOUT_SECONDS": "analytics.queryTimeoutSeconds",
    "ANALYTICS_MAX_RESULT_ROWS": "analytics.maxResultRows",
    "CLICKHOUSE_URL": "clickhouse.endpoint",
    "CLICKHOUSE_DATABASE": "clickhouse.database",
    "CLICKHOUSE_CLUSTER": "clickhouse.cluster",
    "CLICKHOUSE_CA_SECRET": "clickhouse.caSecret",
    "CLICKHOUSE_USER": "clickhouse.users.writer",
    "CLICKHOUSE_QUERY_USER": "clickhouse.users.reader",
    "CLICKHOUSE_COLLECTOR_USER": "clickhouse.users.collector",
    "CLICKHOUSE_EXISTING_SECRET": "clickhouse.existingSecret",
    "CLICKHOUSE_PASSWORD": "clickhouse.writerPassword",
    "CLICKHOUSE_QUERY_PASSWORD": "clickhouse.readerPassword",
    "CLICKHOUSE_COLLECTOR_PASSWORD": "clickhouse.collectorPassword",
    "TELEMETRY_ENABLED": "telemetry.enabled",
    "TELEMETRY_DATABASE": "telemetry.database",
    "TELEMETRY_RETENTION_DAYS": "telemetry.retentionDays",
    "OTEL_COLLECTOR_IMAGE": "telemetry.collector.image",
    "OTLP_TOKEN_SECRET": "telemetry.existingSecret",
    "OTLP_TOKEN": "telemetry.token",
}

#: Never sent, and useless in a Secret: the chart gives the services a value of its own, which
#: beats the Secret's. -> the chart values to set instead.
VALUES_FILE_ONLY: Dict[str, Tuple[str, ...]] = {
    "DB_POOL_SIZE": ("reflowManager.dbPool.size", "worker.dbPool.size"),
    "DB_MAX_OVERFLOW": ("reflowManager.dbPool.maxOverflow", "worker.dbPool.maxOverflow"),
    "PIPELINE_MODULE": ("reflowManager.pipelineModule",),
    "REFLOWFY_RATE_SCHEDULER": ("reflowManager.rateScheduler",),
    "REFLOWFY_RATE_SCHEDULER_TOKEN": ("reflowManager.rateSchedulerSecret",),
}

#: In ``.env`` for this machine only: building images, the compose stack and the CLI. The chart
#: fixes the workers' metrics port, the services' names and the sampler; ``history_notes`` says
#: what a cluster needs in place of ``CLICKHOUSE_CA_CERTS``.
LOCAL_ONLY: FrozenSet[str] = frozenset(
    {
        "PYTHON_IMAGE",
        "REFLOWFY_BASE_IMAGE",
        "REFLOWFY_VERSION",
        "PGADMIN_IMAGE",
        "METRICS_PORT",
        "OTEL_SERVICE_NAME",
        "OTEL_TRACES_SAMPLER",
        "CLICKHOUSE_IMAGE",
        "CLICKHOUSE_CA_CERTS",
        "REFLOWFY_DOCS_URL",
        "REFLOWFY_NO_MENU",
    }
)

#: Every name Reflowfy has a meaning for; any other is the user's own.
_KNOWN: FrozenSet[str] = LOCAL_ONLY | DEPLOY_ONLY | {*OPTIONS, *CHART_VALUES, *HISTORY_VALUES}


def chart_values(telemetry: bool) -> Dict[str, str]:
    """Chart value -> its setting, for those that are set. ``telemetry``: the chart runs a
    collector of its own, and refuses an endpoint beside it."""
    values = {key: os.getenv(name, "").strip() for name, key in CHART_VALUES.items()}
    if telemetry:
        del values[CHART_VALUES["OTEL_EXPORTER_OTLP_ENDPOINT"]]
    # What `reflowfy init` used to write for this machine: a cluster is never "local".
    if values[CHART_VALUES["ENVIRONMENT"]] == "local":
        del values[CHART_VALUES["ENVIRONMENT"]]
    parks = CHART_VALUES["REFLOWFY_PARK_CHUNKS"]
    if values[parks]:  # the worker takes 1 for true, the chart does not
        values[parks] = str(values[parks].lower() in ("1", "true")).lower()
    return {key: value for key, value in values.items() if value}


def _names(path: Path) -> List[str]:
    return list(dotenv_values(path, interpolate=False)) if path.is_file() else []


def _compose_text(root: Path) -> str:
    """The project's docker-compose.yml without its comments; "" when it has none."""
    path = root / _COMPOSE_FILE
    text = path.read_text(encoding="utf-8") if path.is_file() else ""
    return "\n".join(x for x in text.splitlines() if not x.lstrip().startswith("#"))


def _reads_literally(root: Path) -> bool:
    """Whether the containers get ``.env.pipelines`` as it is written: ``init``'s compose file
    says so. Without it Compose drops quotes and reads ``$word`` as a variable."""
    return "format: raw" in _compose_text(root)


def _literal(path: Path) -> Dict[str, str]:
    """``KEY=value`` lines, each value as written: how ``format: raw`` and
    ``kubectl create secret --from-env-file`` read the file."""
    found: Dict[str, str] = {}
    for line in path.read_text(encoding="utf-8-sig").splitlines():
        name, equals, value = line.lstrip().partition("=")
        if name.strip() and equals and not name.startswith("#"):
            found[name.strip()] = value
    return found


def load_pipelines_env(root: Path) -> None:
    """Put ``.env.pipelines`` in this process's environment, as the containers get it. What is
    set already (the shell, ``.env``) stays."""
    path = project_file(root, PIPELINES_ENV)
    if not path.is_file():
        return
    if not _reads_literally(path.parent):
        load_dotenv(dotenv_path=path)
        return
    for name, value in _literal(path).items():
        os.environ.setdefault(name, value)


def own_variables(root: Path) -> Tuple[List[str], List[str]]:
    """The names only the user's code can read: in ``.env``, and in ``.env.pipelines``."""
    in_env = [name for name in _names(project_file(root, ".env")) if name not in _KNOWN]
    return in_env, _names(project_file(root, PIPELINES_ENV))


def pipelines_env_note(
    root: Path, whole: Optional[str], sent: AbstractSet[str] = frozenset()
) -> Optional[str]:
    """What this deploy does about the user's own variables: names, never a value. ``whole``: the
    Secrets and ConfigMaps the services take whole; ``sent``: the
    ones that deploy/values.yaml gives the services by name (``extraEnv``)."""
    in_env, in_file = own_variables(root)
    names = ", ".join(
        name
        for name in dict.fromkeys(in_file + in_env)
        if name not in sent and name not in VALUES_FILE_ONLY
    )
    if whole:
        holds = f"; it must hold {names}" if names else ""
        return f"The pipelines' variables come from {whole}{holds}."
    if not names:
        return None
    return (
        f"⚠️  Not sent to the cluster: {names}. deploy knows no setting of that name, so a "
        f'pipeline that reads one (secret("...")) fails there. Put them in {PIPELINES_ENV}, run '
        f"`kubectl create secret generic reflowfy-pipelines -n NAMESPACE --from-env-file={PIPELINES_ENV}` and "
        "deploy with --env-from-secret reflowfy-pipelines (or PIPELINE_ENV_SECRET in .env)."
    )


def values_file_note(
    root: Path, is_set: Callable[[str], bool], sent: AbstractSet[str] = frozenset()
) -> Optional[str]:
    """The project's variables that only a chart value can set. ``is_set``: whether this deploy
    gives the chart a value for that key; ``sent``: as for `pipelines_env_note`."""
    in_env, in_file = own_variables(root)
    ignored = [
        f"{name} (set {' and '.join(VALUES_FILE_ONLY[name])})"
        for name in dict.fromkeys(in_file + in_env)
        if name in VALUES_FILE_ONLY
        and name not in sent
        and not any(map(is_set, VALUES_FILE_ONLY[name]))
    ]
    if not ignored:
        return None
    return (
        f"⚠️  Not used by the cluster: {', '.join(ignored)}. The chart has values of its own for "
        "these, which also beat a Secret's: put yours in deploy/values.yaml."
    )


def _scaffold_passes() -> Set[str]:
    """The variables that ``init``'s compose file gives the services from ``.env``."""
    compose = template_path("docker-compose.yml").read_text(encoding="utf-8")
    return set(re.findall(r"^ +([A-Z][A-Z0-9_]*): \$\{\1\b", compose, re.MULTILINE))


def _changed_settings(root: Path) -> List[str]:
    """Reflowfy's own settings that the project's ``.env`` sets to something else than
    ``init`` wrote there."""
    scaffold = dotenv_values(template_path(".env.template"), interpolate=False)
    path = root / ".env"
    values = dotenv_values(path, interpolate=False) if path.is_file() else {}
    return [
        name
        for name, value in values.items()
        if name in _KNOWN and value and value != scaffold.get(name)
    ]


def compose_env_note(root: Path) -> Optional[str]:
    """The variables that `reflowfy run`'s containers do not get, if any: the user's own, and
    settings that an older project's compose file does not pass on."""
    # Compose takes the file of the nearest folder above too, and the .env beside it.
    above = (up for up in root.absolute().parents if (up / _COMPOSE_FILE).is_file())
    root = root if (root / _COMPOSE_FILE).is_file() else next(above, root)
    compose = _compose_text(root)
    passed = set(re.findall(r"\w+", compose))
    in_env, in_file = own_variables(root)
    reads_file = PIPELINES_ENV in compose
    missing = [name for name in in_env if name not in in_file and name not in passed]
    if not reads_file:
        missing += [name for name in in_file if name not in passed]
    settings = _scaffold_passes() - passed - set(in_file)
    missing += [name for name in _changed_settings(root) if name in settings]
    if not missing:
        return _expanded_note(root) if reads_file else None
    fix = f"put them in {PIPELINES_ENV}"
    if not reads_file:
        fix += (
            f" and add `env_file: [{{path: {PIPELINES_ENV}, required: false, format: raw}}]` to the "
            "reflow-manager and api services in docker-compose.yml"
        )
    return f"⚠️  The containers do not get {', '.join(missing)}: {fix}."


def _expanded_note(root: Path) -> Optional[str]:
    """The variables an older project's containers get changed: Compose reads ``pa$word`` as
    ``pa``, while `reflowfy test` and the cluster's Secret have it whole."""
    path = root / PIPELINES_ENV
    if _reads_literally(root) or not path.is_file():
        return None
    # Not in single quotes, where Compose reads no variable either.
    changed = [n for n, v in _literal(path).items() if re.search(r"^(?!').*\$[A-Za-z_{]", v)]
    if not changed:
        return None
    return (
        f"⚠️  The containers get {', '.join(changed)} without the part from the $ on: Docker "
        f"Compose reads it as a variable. Write `env_file: [{{path: {PIPELINES_ENV}, required: "
        "false, format: raw}]` in the reflow-manager and api services of docker-compose.yml "
        "(Docker Compose 2.30 or later), and no quotes in the file."
    )
