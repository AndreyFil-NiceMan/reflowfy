"""Where each Helm setting of `reflowfy deploy` comes from, and which one wins.

Weakest first: the chart's defaults, deploy's own and `.env` (or the environment), the project's
values files, an option typed on the command line, `--set`. Helm itself ranks every `--set` above
every file, so a setting from `.env` is sent only when no values file has it.
"""

import json
import os
import re
from decimal import Decimal
from pathlib import Path
from typing import Any, Dict, List, NoReturn, Optional, Tuple, cast

import typer
import yaml

from reflowfy.cli import SHELL_ENV
from reflowfy.cli.utils import console

#: Read by every deploy when the project has it; `reflowfy init` writes it.
VALUES_FILE = Path("deploy") / "values.yaml"

#: Settings `reflowfy init` writes to .env that have no option of their own.
ENV_SETTINGS = {
    "KAFKA_SECURITY_PROTOCOL": "kafka.sasl.securityProtocol",
    "KAFKA_SASL_MECHANISM": "kafka.sasl.mechanism",
    "LOG_LEVEL": "reflowManager.logLevel",
    "LOG_JSON": "observability.logJson",
    "ENVIRONMENT": "observability.environment",
    "ELASTIC_LOG_INDEX": "observability.elasticLog.index",
    "ELASTIC_LOG_VERIFY_CERTS": "observability.elasticLog.verifyCerts",
    "ELASTIC_LOG_CA_CERTS": "observability.elasticLog.caCerts",
    "OTEL_EXPORTER_OTLP_ENDPOINT": "observability.otel.endpoint",
    "OTEL_TRACES_SAMPLER_ARG": "observability.otel.tracesSamplerArg",
}

#: The source of a value nobody chose.
_DEFAULT = "deploy's default"

_QUANTITY = re.compile(r"(\d+(?:\.\d+)?)([EPTGMk]|[EPTGMK]i)?")
_UNITS = {"": 1, "k": 10**3}
_UNITS.update({unit: 10 ** (3 * n) for n, unit in enumerate("MGTPE", 2)})
_UNITS.update({f"{unit}i": 1024**n for n, unit in enumerate("KMGTPE", 1)})


def is_secret_key(key: str) -> bool:
    """A key whose value is a credential: judged by its last part, so the *name* of a
    secret (``existingSecret``, ``imagePullSecrets[0].name``) is not one."""
    leaf = key.rsplit(".", 1)[-1].lower()
    return "password" in leaf or "token" in leaf


def storage_bytes(size: str) -> Optional[Decimal]:
    """A Kubernetes storage size (10Gi, 500M) in bytes; None when it is not one."""
    match = _QUANTITY.fullmatch(size)
    return Decimal(match[1]) * _UNITS[match[2] or ""] if match else None


def read_values(path: Path) -> Dict[str, Any]:
    """A values file as a dict, or exit 1 saying what is wrong with it."""
    try:
        loaded: Any = yaml.safe_load(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, yaml.YAMLError) as exc:
        reason = exc.strerror if isinstance(exc, OSError) else exc
        fail(f"Could not read the values file {path}: {reason}")
    if loaded is None:  # empty, or comments only: what `init` writes
        return {}
    if not isinstance(loaded, dict):
        fail(f"The values file {path} must hold settings such as `worker:`, not a list or a text.")
    return cast(Dict[str, Any], loaded)


def fail(message: str) -> NoReturn:
    console.print(f"❌ {message}", style="red", markup=False, soft_wrap=True)
    raise typer.Exit(code=1)


def parse_set(pairs: str) -> List[Tuple[str, str]]:
    """The ``key=value`` pairs of one ``--set``: helm splits it at commas, except escaped ones
    and those of a ``{list}``. Values keep their escapes."""
    parsed: List[Tuple[str, str]] = []
    for pair in re.findall(r"(?:\\.|\{[^}]*\}|[^,\\])+", pairs):
        key, sep, value = pair.partition("=")
        if not sep or not key.strip():
            fail(f"--set takes key=value, for example --set worker.replicaCount=3 (got {key!r}).")
        parsed.append((key.strip(), value))
    return parsed


def flatten(values: Dict[str, Any], prefix: str = "") -> Dict[str, Any]:
    """``{"a": {"b": 1}}`` as ``{"a.b": 1}``. A list stays whole, as Helm replaces it whole."""
    flat: Dict[str, Any] = {}
    for key, value in values.items():
        if isinstance(value, dict) and value:
            flat.update(flatten(cast(Dict[str, Any], value), f"{prefix}{key}."))
        else:
            flat[f"{prefix}{key}"] = value
    return flat


class HelmValues:
    """The settings of one deploy, each from the strongest place that has it."""

    def __init__(self, ctx: typer.Context, files: List[Path], set_options: List[str]) -> None:
        self.files = [VALUES_FILE, *files] if VALUES_FILE.is_file() else list(files)
        self._ctx = ctx
        self._env = {p.name: str(getattr(p, "envvar", None)) for p in ctx.command.params}
        self._from_files: Dict[str, Tuple[Any, str]] = {}
        for path in self.files:
            for key, value in flatten(read_values(path)).items():
                self._from_files[key] = (value, path.as_posix())
        self._set = [pair for option in set_options for pair in parse_set(option)]
        self._sent: Dict[str, Tuple[Any, str]] = {}

    def _source(self, option: Optional[str]) -> str:
        """``--workers``, ``.env (WORKERS)``, ``environment (WORKERS)`` or `_DEFAULT`."""
        source = self._ctx.get_parameter_source(option) if option else None
        name = source.name if source else ""
        if option and name == "COMMANDLINE":
            return f"--{option.replace('_', '-')}"
        return _env_source(self._env[option]) if option and name == "ENVIRONMENT" else _DEFAULT

    def typed(self, option: str) -> bool:
        """Whether the option was given on the command line."""
        return self._source(option).startswith("--")

    def _chosen(self, key: str) -> Optional[Tuple[Any, str]]:
        """What --set or a values file says about ``key``."""
        for name, value in reversed(self._set):
            if name == key:
                return re.sub(r"\\(.)", r"\1", value), "--set"
        # `imagePullSecrets[0].name` is part of the list `imagePullSecrets`
        return self._from_files.get(key.partition("[")[0])

    def get(self, key: str, value: Any = None, option: Optional[str] = None) -> Any:
        """What the release will use for ``key`` when deploy itself has ``value``."""
        chosen = self._chosen(key)
        if chosen is None or (chosen[1] != "--set" and self._source(option).startswith("--")):
            return value
        return chosen[0]

    def flag(self, key: str, value: bool, option: str) -> bool:
        """Send an on/off setting as `put` does, and return what the release will use."""
        self.put(key, str(value).lower(), option)
        # ``--set x=false`` is a text.
        return str(self.get(key, value, option)).lower() == "true"

    def put(self, key: str, value: Any, option: Optional[str] = None, source: str = "") -> None:
        """Send ``key=value``, unless a values file has it and ``option`` was not typed."""
        source = source or self._source(option)
        chosen = self._chosen(key)
        if chosen is None or source.startswith("--"):
            self._sent[key] = (value, source)
            return
        if source != _DEFAULT and str(chosen[0]).lower() != str(value).lower():
            shown = "" if is_secret_key(key) else f" = {chosen[0]}"
            console.print(
                f"ℹ️  {key}{shown} from {chosen[1]}; {source} is not used",
                style="dim",
                markup=False,
                soft_wrap=True,
            )

    def put_env_settings(self) -> None:
        """The .env settings with no option of their own."""
        for name, key in ENV_SETTINGS.items():
            value = os.environ.get(name, "").strip()
            # The .env `init` writes says `local`, for the stack on the developer's machine.
            if value and (name, value) != ("ENVIRONMENT", "local"):
                self.put(key, value, source=_env_source(name))

    def helm_args(self) -> Tuple[List[str], Dict[str, Any]]:
        """The ``-f`` and ``--set`` arguments, and the credentials as nested values: a ``--set``
        is visible to every user of the machine (``ps``) while helm runs, a file only its owner
        can read is not."""
        args = [part for path in self.files for part in ("-f", str(path))]
        secrets: Dict[str, Any] = {}
        # Helm reads a backslash as an escape, so both it and the comma are escaped.
        ours = [
            (key, re.sub(r"([\\,])", r"\\\1", str(value))) for key, (value, _) in self._sent.items()
        ]
        for key, value in ours + self._set:
            if value and is_secret_key(key) and "[" not in key:
                *parents, leaf = key.split(".")
                node = secrets
                for part in parents:
                    node = node.setdefault(part, {})
                # A string, as with --set-string: a password of digits must not become a number.
                node[leaf] = re.sub(r"\\(.)", r"\1", value)
            else:
                args += ["--set", f"{key}={value}"]
        return args, secrets

    def report(self) -> List[str]:
        """``key = value  (where from)`` per setting that is sent to the chart."""
        final = {**self._from_files, **self._sent}
        final.update({key: (value, "--set") for key, value in self._set})
        return [
            f"{key} = {'***' if is_secret_key(key) else _text(value)}  ({source})"
            for key, (value, source) in sorted(final.items())
        ]


def _env_source(name: str) -> str:
    return f"{'environment' if name in SHELL_ENV else '.env'} ({name})"


def _text(value: Any) -> str:
    return value if isinstance(value, str) else json.dumps(value, default=str)


def hide_secrets(manifests: str) -> str:
    """Rendered manifests with the data of every Secret hidden."""
    shown: List[str] = []
    for document in re.split(r"^---\s*$", manifests, flags=re.MULTILINE):
        if re.search(r"^kind:\s*[\"']?Secret\b", document, flags=re.MULTILINE):
            secret = cast(Dict[str, Any], yaml.safe_load(document))
            for part in ("data", "stringData"):
                if secret.get(part):
                    secret[part] = {name: "***" for name in secret[part]}
            document = "\n" + yaml.safe_dump(secret, sort_keys=False)
        shown.append(document)
    return "---".join(shown)
