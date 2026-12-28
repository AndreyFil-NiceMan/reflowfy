"""Where each Helm setting of `reflowfy deploy` comes from, and which one wins.

Weakest first: the chart's defaults, deploy's own and `.env` (or the environment), the project's
values files, an option typed on the command line, `--set`. Helm itself ranks every `--set` above
every file, so a setting from `.env` is sent only when no values file has it.
"""

import json
import re
from decimal import Decimal
from pathlib import Path
from typing import Any, Collection, Dict, List, NoReturn, Optional, Set, Tuple, cast

import typer
import yaml

from reflowfy.cli import SHELL_ENV
from reflowfy.cli.deploy_values import OPTIONS
from reflowfy.cli.project import project_file
from reflowfy.cli.utils import console
from reflowfy.core.secrets import mask_url_passwords_in_text

#: Read by every deploy when the project has it; `reflowfy init` writes it.
VALUES_FILE = Path("deploy") / "values.yaml"

#: The source of a value nobody chose.
_DEFAULT = "deploy's default"

#: The name of an environment variable that holds a credential.
_SECRET_NAME = re.compile(
    r"PASS|PWD|TOKEN|SECRET|CREDENTIAL|(?:API|PRIVATE|ACCESS)[_.-]?KEY|_KEY\b", re.IGNORECASE
)
#: Such a variable with its value and the further lines of the value.
_SECRET_VARIABLE = re.compile(
    rf"^( *- name: \"?(?=[\w.-]*(?:{_SECRET_NAME.pattern}))[\w.-]+\"?\n( *)value: ).*"
    r"(?:\n(?:(?:\2 +[^ \n].*)|(?: *$)))*",
    re.IGNORECASE | re.MULTILINE,
)

#: ``password: x`` in an annotation or in the settings of a KEDA trigger, with its further lines.
_SECRET_LINE = re.compile(
    r"^( *)(- )?(\"?)(?=[\w./-]*(?:password|token))([\w./-]+)\3: +"
    r"(\S.*(?:\n(?:(?:\1(?(2)  ) +[^ \n].*)|(?: *$)))*)",
    re.IGNORECASE | re.MULTILINE,
)

_COPIED = {"resources", "limits", "requests", "annotations"}

_QUANTITY = re.compile(r"(\d+(?:\.\d+)?)([EPTGMk]|[EPTGMK]i)?")
_UNITS = {"": 1, "k": 10**3}
_UNITS.update({unit: 10 ** (3 * n) for n, unit in enumerate("MGTPE", 2)})
_UNITS.update({f"{unit}i": 1024**n for n, unit in enumerate("KMGTPE", 1)})


def is_secret_key(key: str) -> bool:
    """A key whose value is a credential: judged by its last part, so the *name* of a
    secret (``existingSecret``, ``imagePullSecrets[0].name``) or of a key in one
    (``existingSecretPasswordKey``) is not one."""
    leaf = _parts(key)[-1].lower()
    return ("password" in leaf or "token" in leaf) and not leaf.endswith("key")


def _is_credential(key: str, value: Any) -> bool:
    """Also a password inside a URL; not a switch such as ``usePasswordFiles: false``."""
    text = str(value)
    if is_secret_key(key):
        return text.lower() not in ("true", "false")
    return _without_passwords(text) != text


def _without_passwords(text: str) -> str:
    return mask_url_passwords_in_text(text) or ""


def _parts(key: str) -> List[str]:
    """``a.b\\.c`` as ``["a", "b.c"]``."""
    return [part.replace("\\.", ".") for part in re.split(r"(?<!\\)\.", key)]


def storage_bytes(size: str) -> Optional[Decimal]:
    """A Kubernetes storage size (10Gi, 500M) in bytes; None when it is not one."""
    match = _QUANTITY.fullmatch(size)
    return Decimal(match[1]) * _UNITS[match[2] or ""] if match else None


def read_values(path: Path) -> Dict[str, Any]:
    """A values file as a dict, or exit 1 saying what is wrong with it."""
    try:
        loaded: Any = yaml.safe_load(path.read_text(encoding="utf-8"))
    except yaml.MarkedYAMLError as exc:
        # Not what the error says: it quotes the line, which can hold a password.
        line = f"line {exc.problem_mark.line + 1}" if exc.problem_mark else "it"
        fail(
            f"Could not read the values file {path}: {line} is not valid YAML. A text with "
            "special characters needs 'single quotes' around it."
        )
    except (OSError, ValueError, yaml.YAMLError) as exc:
        reason = exc.strerror if isinstance(exc, OSError) else "it is not valid YAML"
        fail(f"Could not read the values file {path}: {reason}")
    if loaded is None:  # empty, or comments only: what `init` writes
        return {}
    if not isinstance(loaded, dict):
        fail(f"The values file {path} must hold settings such as `worker:`, not a list or a text.")
    return cast(Dict[str, Any], loaded)


def chart_sections(chart: Path) -> Set[str]:
    """The keys of the chart that hold other settings, such as ``worker.keda``."""
    keys = flatten(read_values(chart / "values.yaml"))
    sections = {key[: dot.start()] for key in keys for dot in re.finditer(r"(?<!\\)\.", key)}
    # The chart copies these as they are, so `limits:` with nothing below it means "no limits".
    return {key for key in sections if _parts(key)[-1] not in _COPIED}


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
            # The part itself is not shown: it can be the rest of a password with a comma.
            fail(
                "--set takes key=value, for example --set worker.replicaCount=3. "
                "Write a comma inside a value as \\,"
            )
        parsed.append((key.strip(), value))
    return parsed


def flatten(values: Dict[str, Any], prefix: str = "") -> Dict[str, Any]:
    """``{"a": {"b": 1}}`` as ``{"a.b": 1}``. A list stays whole, as Helm replaces it whole. A dot
    inside a key is escaped, as in ``--set``."""
    flat: Dict[str, Any] = {}
    for name, value in values.items():
        key = str(name).replace(".", "\\.")
        if isinstance(value, dict) and value:
            flat.update(flatten(cast(Dict[str, Any], value), f"{prefix}{key}."))
        else:
            flat[f"{prefix}{key}"] = value
    return flat


class HelmValues:
    """The settings of one deploy, each from the strongest place that has it.

    A setting of ``OPTIONS`` is asked for and sent by its chart key alone: the command's option for
    it is known here. Of any other setting deploy says what it would send (``value``) and, when
    that comes from an option, which (``option``).
    """

    def __init__(
        self, ctx: typer.Context, files: List[Path], set_options: List[str], chart: Path
    ) -> None:
        own = project_file(Path("."), VALUES_FILE.as_posix())
        self.files = [own, *files] if own.is_file() else list(files)
        self._ctx = ctx
        self._env = {p.name: str(getattr(p, "envvar", None)) for p in ctx.command.params}
        #: Chart key -> its option's value, None when not given, and the option.
        self._options = {
            OPTIONS[variable]: (_as_sent(OPTIONS[variable], ctx.params[option]), option)
            for option, variable in self._env.items()
            if option and variable in OPTIONS
        }
        self._from_files: Dict[str, Tuple[Any, str]] = {}
        for path in self.files:
            if "," in str(path):
                fail(f"--values {path}: give each file its own --values.")
            for key, value in flatten(read_values(path)).items():
                if value == {} and any(old.startswith(f"{key}.") for old in self._from_files):
                    continue  # adds nothing to what an earlier file has there
                # A section replaces a value and the other way round, as in Helm.
                for old in list(self._from_files):
                    if old.startswith(f"{key}.") or key.startswith(f"{old}."):
                        del self._from_files[old]
                self._from_files[key] = (value, path.as_posix())
        self._set = [pair for option in set_options for pair in parse_set(option)]
        self._sent: Dict[str, Tuple[Any, str]] = {}
        self._refuse_what_helm_ignores(chart_sections(chart))

    def _refuse_what_helm_ignores(self, sections: Set[str]) -> None:
        """Mistakes that Helm drops without a word, or answers with an error of its own code."""
        for key, (value, path) in self._from_files.items():
            if key in sections and not isinstance(value, dict):
                _no_settings_below(path, key)
            parent = ""
            for part in re.split(r"(?<!\\)\.", key):
                # A name with a slash is an annotation or a label.
                if "\\." in part and "/" not in part and (not parent or parent in sections):
                    names = _parts(part)[0].split(".")
                    fail(
                        f"{path}: write {'.'.join(names)} as nested settings, "
                        f"{': {'.join(names)}: ...{'}' * (len(names) - 1)}"
                    )
                parent = f"{parent}.{part}" if parent else part
            if (
                is_secret_key(key)
                and isinstance(value, (int, float))
                and not isinstance(value, bool)
            ):
                fail(f"{path}: {key} is a number for Helm. Put 'single quotes' around it.")
        named = {key: value for key, value in self._set if key.endswith(".name")}
        for key, value in self._set:
            # In `extraEnvVars[0].value`, only the name beside it says what the value is.
            name = named.get(f"{key[:-6]}.name", "secret") if key.endswith(".value") else ""
            if "[" in key and (_is_credential(key, value) or _SECRET_NAME.search(name)):
                fail(
                    f"--set {key}: put this list in a values file instead. A credential in --set "
                    "is visible to every user of the machine."
                )
            if key in sections:
                fail(f"--set {key}: name a setting below it, such as {key}.<setting>=<value>.")

    def _source(self, option: Optional[str]) -> str:
        """``--workers``, ``.env (WORKERS)``, ``environment (WORKERS)`` or `_DEFAULT`."""
        source = self._ctx.get_parameter_source(option) if option else None
        name = source.name if source else ""
        if option and name == "COMMANDLINE":
            return f"--{option.replace('_', '-')}"
        return env_source(self._env[option]) if option and name == "ENVIRONMENT" else _DEFAULT

    def length(self, key: str) -> int:
        """How many items a values file gives the list ``key``."""
        return len(_dicts(self._from_files.get(key)))

    def typed(self, option: str) -> bool:
        """Whether the option was given on the command line."""
        return self._source(option).startswith("--")

    def _chosen(self, key: str) -> Optional[Tuple[Any, str]]:
        """What --set or a values file says about ``key``. A key with nothing after it (null)
        says nothing in a file; ``--set key=null`` removes the setting."""
        for name, value in reversed(self._set):
            if name == key:
                return None if value == "null" else re.sub(r"\\(.)", r"\1", value), "--set"
        # `imagePullSecrets[0].name` is part of the list `imagePullSecrets`
        chosen = self._from_files.get(key.partition("[")[0])
        if chosen is None or chosen[0] is None:
            return None
        # So does a blank credential: the chart's own values.yaml has it, ready to be copied.
        credential = is_secret_key(key) or key.endswith(".existingSecret")
        return None if credential and chosen[0] == "" else chosen

    def _given(self, key: str, value: Any, option: Optional[str]) -> Tuple[Any, Optional[str]]:
        """What deploy itself has for ``key``: its option's value, when the caller names none."""
        return self._options.get(key, (None, option)) if value is None else (value, option)

    def get(self, key: str, value: Any = None, option: Optional[str] = None) -> Any:
        """What the release will use for ``key`` when deploy itself has ``value``."""
        value, option = self._given(key, value, option)
        chosen = self._chosen(key)
        if chosen is None or (chosen[1] != "--set" and self._source(option).startswith("--")):
            return value
        return chosen[0]

    def is_on(self, key: str, value: Optional[bool] = None) -> bool:
        """`get` for an on/off setting: ``--set x=false`` is a text."""
        chosen = self._from_files.get(key)
        if chosen and isinstance(chosen[0], str):  # the chart takes any text for "on"
            fail(f"{chosen[1]}: {key} must be true or false, without quotes.")
        return str(self.get(key, value)).lower() == "true"

    def put_options(self, leave_out: Collection[str]) -> None:
        """Send every option that was given, but for the credentials (`put_credential`) and the
        settings that this deploy has no use for."""
        for key, (value, option) in self._options.items():
            credential = is_secret_key(key) or key.endswith(".existingSecret")
            if value is not None and not credential and key not in leave_out:
                self.put(key, value, option)

    def put(self, key: str, value: Any, option: Optional[str] = None, source: str = "") -> None:
        """Send ``key=value``, unless a values file has it and ``option`` was not typed."""
        source = source or self._source(option)
        for parent, (held, path) in self._from_files.items():
            # `extraEnvFrom[0].secretRef.name` needs a list, `worker.keda.enabled` a section
            for sign, kind in ((".", dict), ("[", list)):
                if key.startswith(f"{parent}{sign}") and not isinstance(held, kind):
                    _no_settings_below(path, parent)
        chosen = self._chosen(key)
        if chosen is None or source.startswith("--"):
            self._sent[key] = (value, source)
            return
        if source != _DEFAULT and str(chosen[0]).lower() != str(value).lower():
            shown = "" if _is_credential(key, chosen[0]) else f" = {chosen[0]}"
            console.print(
                f"ℹ️  {key}{shown} from {chosen[1]}; {source} is not used",
                style="dim",
                markup=False,
                soft_wrap=True,
            )

    def keep(self, key: str, value: str, source: str) -> None:
        """Send ``key=value`` whatever the files say."""
        self._set = [pair for pair in self._set if pair[0] != key]
        self._sent[key] = (value, source)

    def _strength(self, key: str, value: Optional[str], option: Optional[str]) -> int:
        chosen = self._chosen(key)
        if chosen and chosen[1] == "--set":
            return 4 if chosen[0] else 0
        if value and option and self.typed(option):
            return 3
        return 2 if chosen and chosen[0] else int(bool(value))

    def put_credential(
        self,
        key: str,
        secret_key: str,
        value: Optional[str] = None,
        secret: Optional[str] = None,
        source: str = "",
    ) -> bool:
        """Send a credential, or the name of the existing secret that holds it, whichever comes
        from the stronger place: the chart itself always prefers the secret. False: neither is
        set."""
        value, option = self._given(key, value, None)
        secret, secret_option = self._given(secret_key, secret, None)
        by_value = self._strength(key, value, option)
        by_secret = self._strength(secret_key, secret, secret_option)
        if by_value > by_secret:
            self._send_credential(key, value, source or self._source(option), by_value)
            if by_secret:
                self.keep(secret_key, "", f"{key} is used instead")
        else:
            from_option = self._source(secret_option)
            self._send_credential(
                secret_key, secret, from_option if secret_option else source, by_secret
            )
        return bool(by_value or by_secret)

    def _send_credential(self, key: str, value: Optional[str], source: str, strength: int) -> None:
        if value and strength in (1, 3):  # also over a blank in a file, which sets nothing
            self.keep(key, value, source)
        elif value:
            self.put(key, value, source=source)

    def pipeline_env(self) -> Tuple[Optional[str], Set[str]]:
        """What brings the pipelines' variables to the cluster, after every `put`: the Secrets and
        ConfigMaps taken whole ("the Secret a"), and the names given one by one."""
        whole: List[str] = []
        names: Set[str] = set()
        for service in ("", "api.", "reflowManager.", "worker."):
            for item in _dicts(self._from_files.get(f"{service}extraEnv")):
                names.add(str(item.get("name")))
            for item in _dicts(self._from_files.get(f"{service}extraEnvFrom")):
                for kind in ("secret", "configMap"):
                    for ref in _dicts(([item.get(f"{kind}Ref")], "")):
                        whole.append(f"the {kind[0].upper()}{kind[1:]} {ref.get('name')}")
        for key, value in [(k, v) for k, (v, _) in self._sent.items()] + self._set:
            taken = re.fullmatch(r"(?:\w+\.)?extraEnvFrom\[\d+\]\.(secret|configMap)Ref\.name", key)
            if taken:
                whole.append(f"the {taken[1][0].upper()}{taken[1][1:]} {value}")
            elif re.fullmatch(r"(\w+\.)?extraEnv\[\d+\]\.name", key):
                names.add(value)
        return " and ".join(dict.fromkeys(whole)) or None, names

    def helm_args(self) -> Tuple[List[str], Dict[str, Any]]:
        """The ``-f`` and ``--set`` arguments, and the credentials as nested values: a ``--set``
        is visible to every user of the machine (``ps``) while helm runs, a file only its owner
        can read is not."""
        args = [part for path in self.files for part in ("-f", str(path))]
        secrets: Dict[str, Any] = {}
        # Escaped, or helm reads `{a}` as a list (a ClickHouse cluster may be the macro
        # `{cluster}`) and a comma as the next pair.
        ours = [
            (key, re.sub(r"([\\,{}])", r"\\\1", str(value)), False)
            for key, (value, _) in self._sent.items()
        ]
        for key, value, removes in ours + [(k, v, v == "null") for k, v in self._set]:
            if value and _is_credential(key, value):
                *parents, leaf = _parts(key)
                node = secrets
                for part in parents:
                    node = node.setdefault(part, {})
                # A string, as with --set-string: a password of digits must not become a number.
                node[leaf] = None if removes else re.sub(r"\\(.)", r"\1", value)
            else:
                args += ["--set", f"{key}={value}"]
        return args, secrets

    def _final(self) -> Dict[str, Tuple[Any, str]]:
        final = {**self._from_files, **self._sent}
        final.update({key: (value, "--set") for key, value in self._set})
        return final

    def sets(self, key: str) -> bool:
        """Whether the chart gets a value for ``key``, after every `put`."""
        return self._final().get(key, (None, ""))[0] not in (None, "", "null")

    def report(self) -> List[str]:
        """``key = value  (where from)`` per setting that is sent to the chart."""
        return [
            f"{key} = {_masked(value, key)}  ({source})"
            for key, (value, source) in sorted(self._final().items())
        ]


def _as_sent(key: str, value: Any) -> Any:
    """An option's value as the chart gets it, None when there is none. Only a password keeps the
    spaces around it."""
    if isinstance(value, bool):
        return str(value).lower()
    if isinstance(value, str) and not key.lower().endswith("password"):
        value = value.strip()
    return None if value == "" else value


def env_source(name: str) -> str:
    return f"{'environment' if name in SHELL_ENV else '.env'} ({name})"


def _dicts(chosen: Optional[Tuple[Any, str]]) -> List[Dict[str, Any]]:
    """The items of a list in a values file, without what is no map."""
    if not chosen or not isinstance(chosen[0], list):
        return []
    return [cast(Dict[str, Any], x) for x in cast(List[Any], chosen[0]) if isinstance(x, dict)]


def _no_settings_below(path: str, key: str) -> NoReturn:
    fail(f"{path}: {key} has no settings below it. Add some, or remove the line.")


def _masked(value: Any, key: str) -> str:
    """The value of a setting as a text, with the credentials in it hidden."""
    if is_secret_key(key) and _is_credential(key, value):
        return "***"
    text = value if isinstance(value, str) else json.dumps(_masked_items(value), default=str)
    return _without_passwords(text)


def _masked_items(value: Any) -> Any:
    """A list or map from a values file with the credentials in it hidden, an environment
    variable (``{name: DB_PASSWORD, value: ...}``) included."""
    if isinstance(value, list):
        return [_masked_items(item) for item in cast(List[Any], value)]
    if not isinstance(value, dict):
        return value
    items = {str(key): item for key, item in cast(Dict[Any, Any], value).items()}
    hidden = "value" in items and _SECRET_NAME.search(str(items.get("name")))
    return {
        key: "***" if is_secret_key(key) or (hidden and key == "value") else _masked_items(item)
        for key, item in items.items()
    }


def hide_secrets(manifests: str) -> str:
    """Rendered manifests with the data of every Secret hidden, and the environment variables
    that hold a credential as plain text."""
    shown: List[str] = []
    for document in re.split(r"^---\s*$", manifests, flags=re.MULTILINE):
        if re.search(r"^kind:\s*[\"']?Secret\b", document, flags=re.MULTILINE):
            secret = cast(Dict[str, Any], yaml.safe_load(document))
            for part in ("data", "stringData"):
                if secret.get(part):
                    secret[part] = {name: "***" for name in secret[part]}
            document = "\n" + yaml.safe_dump(secret, sort_keys=False)
        shown.append(document)
    hidden = _SECRET_VARIABLE.sub(r'\1"***"', "---".join(shown))
    return _without_passwords(_SECRET_LINE.sub(_hide_line, hidden))


def _hide_line(line: "re.Match[str]") -> str:
    if not _is_credential(line[4], line[5].strip("\"' \n")):  # blank lines may follow it
        return line[0]
    return f'{line[0][: line.start(5) - line.start()]}"***"'
