"""The context Reflowfy ships for coding agents.

Three things, all inside the package so ``pip install reflowfy`` is enough, network or not:

* a skill, ``SKILL.md``: the workflow, the rules, and which documentation page to read when;
* ``AGENTS.md`` (and a ``CLAUDE.md`` that imports it): the project's instructions;
* the documentation itself, read through :mod:`reflowfy.agent.library` (a docs server's bundle
  that ``reflowfy docs update`` cached, else the copy in the package), printed by
  ``reflowfy docs`` and served to agents by ``reflowfy mcp``.

``install`` writes the first two into a project and points its agents at the docs with an MCP
config: a docs server's ``/mcp`` (``docs="remote"``), or ``reflowfy mcp`` (``"local"``).
The pages are not copied into the project: the agent asks for the one it needs.

Where each tool looks (OpenCode v2 reads the Claude folder too, so one copy serves both):

* ``AGENTS.md`` — OpenCode; ``CLAUDE.md`` — Claude Code, one line that imports ``AGENTS.md``.
* ``.claude/skills/reflowfy/`` — Claude Code, and OpenCode through its compatibility path.
* ``.opencode/skills/reflowfy/`` — OpenCode only, for ``--agent opencode``.
* ``.mcp.json`` — Claude Code's MCP servers; ``opencode.json`` — OpenCode's.
"""

import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple, cast

from reflowfy.agent import library
from reflowfy.agent.library import DEFAULT_ALIASES as ALIASES
from reflowfy.agent.library import Page, UnknownTopic
from reflowfy.observability.logging import get_logger

__all__ = [
    "AGENT_CHOICES",
    "ALIASES",
    "DOCS_CHOICES",
    "InstallResult",
    "MCP_SERVER_NAME",
    "OVERVIEW",
    "Page",
    "UnknownTopic",
    "docs_commit",
    "install",
    "mcp_entries",
    "pages",
    "resolve",
    "skill_dirs",
    "skill_files",
    "topic_text",
    "topic_url",
]

logger = get_logger(__name__)

CONTENT_DIR = Path(__file__).parent / "content"

#: Extra topic: the skill's own router file.
OVERVIEW = "overview"

AGENT_CHOICES: Tuple[str, ...] = ("claude", "opencode", "both")

#: How the project's agents reach the docs: a docs server, ``reflowfy mcp``, or not at all.
DOCS_CHOICES: Tuple[str, ...] = ("remote", "local", "none")

#: The MCP server's name in the project's config. Not ``memory``: Claude Code reserves it.
MCP_SERVER_NAME = "reflowfy-docs"

#: Written to ``CLAUDE.md`` so Claude Code reads the one ``AGENTS.md``.
CLAUDE_MD = "@AGENTS.md\n"

SKILL_NAME = "reflowfy"


def pages() -> List[Page]:
    """Every page of the docs being read, in the site's sidebar order."""
    return library.current().pages


def docs_commit() -> str:
    """The docs repository commit of the pages being read."""
    return library.current().commit


def _local_docs_commit(docs: str) -> Optional[str]:
    """For the install log: the commit `reflowfy mcp` would serve, when the agents read it.

    None for remote docs (the server's commit is not known here), none, or an unreadable
    ``REFLOWFY_DOCS``: the files are written by then, and a log field must not fail them.
    """
    if docs != "local":
        return None
    try:
        return docs_commit()
    except library.BundleError:
        return None


def render(text: str) -> str:
    """Fill the ``{{version}}`` placeholder with the installed reflowfy version."""
    from reflowfy import __version__

    return text.replace("{{version}}", __version__)


def _read(relative: str) -> str:
    return render((CONTENT_DIR / relative).read_text(encoding="utf-8"))


def resolve(topic: str) -> Page:
    """The page a topic names: a page id, an old topic name, or a page id's last part.

    Raises :class:`UnknownTopic` (listing the closest ids, or how to list them all).
    """
    return library.current().resolve(topic)


def topic_text(topic: str) -> str:
    """The Markdown of one topic (or ``overview``, the skill). Raises :class:`UnknownTopic`."""
    if topic == OVERVIEW:
        return _read("SKILL.md")
    bundle = library.current()
    return bundle.text(bundle.resolve(topic))


def topic_url(topic: str) -> str:
    """The online address of one topic (the site's home for ``overview``)."""
    bundle = library.current()
    if topic == OVERVIEW:
        return bundle.site
    return bundle.resolve(topic).url


def skill_files() -> Dict[str, str]:
    """The skill folder's files, keyed by path inside it."""
    return {"SKILL.md": _read("SKILL.md")}


def skill_dirs(agent: str) -> List[str]:
    """Project-relative folders the skill is written to for ``agent``."""
    if agent not in AGENT_CHOICES:
        raise ValueError(f"agent must be one of {', '.join(AGENT_CHOICES)}, got '{agent}'")
    if agent == "opencode":
        return [f".opencode/skills/{SKILL_NAME}"]
    return [f".claude/skills/{SKILL_NAME}"]


@dataclass
class InstallResult:
    """What :func:`install` did, as project-relative paths."""

    created: List[str] = field(default_factory=lambda: [])
    updated: List[str] = field(default_factory=lambda: [])
    kept: List[str] = field(default_factory=lambda: [])
    removed: List[str] = field(default_factory=lambda: [])
    #: Files left alone because they could not be read as JSON, with why.
    unreadable: List[str] = field(default_factory=lambda: [])


def _write(target: Path, relative: str, text: str, result: InstallResult, overwrite: bool) -> None:
    path = target / relative
    if path.exists():
        if not overwrite:
            result.kept.append(relative)
            return
        if path.read_text(encoding="utf-8") == text:
            return
        result.updated.append(relative)
    else:
        result.created.append(relative)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


def _remove_stale(target: Path, folder: str, keep: List[str], result: InstallResult) -> None:
    """Delete what an older install left in the skill folder (the bundled ``docs/`` pages,
    the first release's ``references/``): an agent reading it would get outdated text."""
    root = target / folder
    wanted = {f"{folder}/{name}" for name in keep}
    for path in sorted(root.rglob("*"), reverse=True):
        relative = path.relative_to(target).as_posix()
        if path.is_file() and relative not in wanted:
            path.unlink()
            result.removed.append(relative)
        elif path.is_dir() and not any(path.iterdir()):
            path.rmdir()
    result.removed.sort()


def mcp_entries(target: Path, docs: str, docs_url: Optional[str]) -> Dict[str, Any]:
    """The ``reflowfy-docs`` server entry for each tool's config: ``{"claude": …, "opencode": …}``.

    ``remote`` points at ``<docs_url>/mcp``; ``local`` runs ``reflowfy mcp``, through
    ``uv run`` in a uv project (where reflowfy is a dependency, not on the PATH).
    """
    if docs == "remote":
        base = library.docs_url(docs_url)
        if base is None:
            raise ValueError(f"docs='remote' needs the docs server's address ({library.ENV_URL})")
        url = f"{base}/mcp"
        return {
            "claude": {"type": "http", "url": url},
            "opencode": {"type": "remote", "url": url, "enabled": True},
        }
    command = ["reflowfy", "mcp"]
    if (target / "pyproject.toml").is_file():
        command = ["uv", "run", "--quiet", *command]
    return {
        "claude": {"type": "stdio", "command": command[0], "args": command[1:]},
        "opencode": {"type": "local", "command": command, "enabled": True},
    }


def _write_mcp(
    target: Path,
    relative: str,
    servers_key: str,
    entry: Dict[str, Any],
    skeleton: Dict[str, Any],
    result: InstallResult,
    force: bool,
) -> None:
    """Add the ``reflowfy-docs`` entry to a JSON config, keeping everything else in it."""
    path = target / relative
    config: Dict[str, Any] = dict(skeleton)
    if path.exists():
        try:
            loaded: Any = json.loads(path.read_text(encoding="utf-8"))
            if not isinstance(loaded, dict):
                raise ValueError("not a JSON object")
            config = cast(Dict[str, Any], loaded)
            if not isinstance(config.get(servers_key, {}), dict):
                raise ValueError(f"'{servers_key}' is not an object")
        except ValueError as exc:
            result.unreadable.append(f"{relative} ({exc})")
            return
    servers: Dict[str, Any] = dict(config.get(servers_key) or {})
    if MCP_SERVER_NAME in servers and not force:
        result.kept.append(f"{relative} ({MCP_SERVER_NAME})")
        return
    servers[MCP_SERVER_NAME] = entry
    config[servers_key] = servers
    _write(target, relative, json.dumps(config, indent=2) + "\n", result, overwrite=True)


def install(
    target: Path,
    agent: str = "both",
    force: bool = False,
    docs: str = "local",
    docs_url: Optional[str] = None,
) -> InstallResult:
    """Write the agent context into the project at ``target``.

    The skill folder belongs to reflowfy: it is rewritten every time, so an upgrade
    refreshes it, and a file in it that this version does not ship is removed.
    ``AGENTS.md`` and ``CLAUDE.md`` are the project's own: they are written only when
    missing, unless ``force``. ``agent`` is ``claude``, ``opencode`` or ``both``.

    ``docs`` says how the agents read the documentation: ``remote`` (a docs server's
    ``/mcp``, at ``docs_url``), ``local`` (``reflowfy mcp``) or ``none``. The entry is added to
    ``.mcp.json`` / ``opencode.json`` beside what is there; an existing ``reflowfy-docs``
    entry is kept unless ``force``.
    """
    if docs not in DOCS_CHOICES:
        raise ValueError(f"docs must be one of {', '.join(DOCS_CHOICES)}, got '{docs}'")
    folders = skill_dirs(agent)
    entries = mcp_entries(target, docs, docs_url) if docs != "none" else {}
    result = InstallResult()
    _write(target, "AGENTS.md", _read("AGENTS.md"), result, overwrite=force)
    if agent != "opencode":
        _write(target, "CLAUDE.md", CLAUDE_MD, result, overwrite=force)
    files = skill_files()
    for folder in folders:
        for name, text in files.items():
            _write(target, f"{folder}/{name}", text, result, overwrite=True)
        _remove_stale(target, folder, list(files), result)
    if entries and agent in ("claude", "both"):
        _write_mcp(target, ".mcp.json", "mcpServers", entries["claude"], {}, result, force)
    if entries and agent in ("opencode", "both"):
        skeleton = {"$schema": "https://opencode.ai/config.json"}
        _write_mcp(target, "opencode.json", "mcp", entries["opencode"], skeleton, result, force)
    counts = {
        "agent_target": agent,
        "docs_mode": docs,
        "docs_commit": _local_docs_commit(docs),
        "files_created": len(result.created),
        "files_updated": len(result.updated),
        "files_kept": len(result.kept),
        "files_removed": len(result.removed),
        "files_unreadable": len(result.unreadable),
    }
    logger.info("agent_context_installed", extra=counts)
    return result
