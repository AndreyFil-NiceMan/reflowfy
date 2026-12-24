"""What `reflowfy deploy` sends the chart from the environment or ``.env`` besides its
options, and which variables of the project are the user's own (their pipelines read them).

Helm starts from the chart's defaults on every deploy, so a setting that is only in ``.env``
is one the cluster never sees: each name in ``.env.template`` is an option of ``deploy``, in
``CHART_VALUES``, read by ``history_values`` or ``LOCAL_ONLY`` (test_cli_deploy_values.py).
"""

import os
import re
from pathlib import Path
from typing import AbstractSet, Dict, FrozenSet, List, Optional, Tuple

from dotenv import dotenv_values, load_dotenv

from reflowfy.cli.project import template_path

#: The variables the user's pipelines read (``secret("ORDERS_DB_URL")``): the CLI, docker
#: compose and, as a Secret made from it, the cluster's pods get the same file.
PIPELINES_ENV = ".env.pipelines"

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
}

#: In ``.env`` for this machine only: building images and the compose stack. The chart fixes
#: the workers' metrics port, the services' names and the sampler.
LOCAL_ONLY: FrozenSet[str] = frozenset(
    {
        "PYTHON_IMAGE",
        "REFLOWFY_BASE_IMAGE",
        "REFLOWFY_VERSION",
        "PGADMIN_IMAGE",
        "METRICS_PORT",
        "OTEL_SERVICE_NAME",
        "OTEL_TRACES_SAMPLER",
    }
)

#: Reflowfy's own, whatever follows: options and ``history_values`` name each.
_FRAMEWORK_PREFIXES = ("REFLOWFY_", "ANALYTICS_", "CLICKHOUSE_", "TELEMETRY_", "OTLP_", "OTEL_")


def chart_values(telemetry: bool) -> Dict[str, str]:
    """Chart value -> its setting, for those that are set. ``telemetry``: the chart runs a
    collector of its own, and refuses an endpoint beside it."""
    values = {key: os.getenv(name, "").strip() for name, key in CHART_VALUES.items()}
    if telemetry:
        del values[CHART_VALUES["OTEL_EXPORTER_OTLP_ENDPOINT"]]
    # What `reflowfy init` used to write for this machine: a cluster is never "local".
    if values[CHART_VALUES["ENVIRONMENT"]] == "local":
        del values[CHART_VALUES["ENVIRONMENT"]]
    return {key: value for key, value in values.items() if value}


def _names(path: Path) -> List[str]:
    return list(dotenv_values(path, interpolate=False)) if path.is_file() else []


def _known() -> FrozenSet[str]:
    """Every name the scaffold's files have a meaning for."""
    compose = template_path("docker-compose.yml").read_text()
    return LOCAL_ONLY | {
        *CHART_VALUES,
        *_names(template_path(".env.template")),
        *re.findall(r"\$\{([A-Z][A-Z0-9_]*)", compose),
    }


def _compose_text(root: Path) -> str:
    """The project's docker-compose.yml without its comments; "" when it has none."""
    path = root / "docker-compose.yml"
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
    path = root / PIPELINES_ENV
    if not path.is_file():
        return
    if not _reads_literally(root):
        load_dotenv(dotenv_path=path)
        return
    for name, value in _literal(path).items():
        os.environ.setdefault(name, value)


def own_variables(root: Path) -> Tuple[List[str], List[str]]:
    """The names only the user's code can read: in ``.env``, and in ``.env.pipelines``."""
    known = _known()
    in_env = [
        name
        for name in _names(root / ".env")
        if name not in known and not name.startswith(_FRAMEWORK_PREFIXES)
    ]
    return in_env, _names(root / PIPELINES_ENV)


def pipelines_env_note(
    root: Path, whole: Optional[str], sent: AbstractSet[str] = frozenset()
) -> Optional[str]:
    """What this deploy does about the user's own variables: names, never a value. ``whole``: the
    Secrets and ConfigMaps the services take whole; ``sent``: the
    ones that deploy/values.yaml gives the services by name (``extraEnv``)."""
    in_env, in_file = own_variables(root)
    names = ", ".join(name for name in dict.fromkeys(in_file + in_env) if name not in sent)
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


def compose_env_note(root: Path) -> Optional[str]:
    """The user's own variables that `reflowfy run`'s containers do not get, if any."""
    compose = _compose_text(root)
    passed = set(re.findall(r"\w+", compose))
    in_env, in_file = own_variables(root)
    reads_file = PIPELINES_ENV in compose
    missing = [name for name in in_env if name not in in_file and name not in passed]
    if not reads_file:
        missing += [name for name in in_file if name not in passed]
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
