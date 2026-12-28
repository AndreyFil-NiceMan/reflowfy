"""The context Reflowfy ships for coding agents.

* a skill, ``SKILL.md``: the workflow, the rules, and which documentation page to read when;
* ``AGENTS.md`` (and a ``CLAUDE.md`` that imports it): the project's instructions.

The documentation itself is not in the package: agents read it from the reflowfy-docs server
(the docs site's image) over MCP. ``install`` writes the two files above into a project and
the server's ``<url>/mcp`` into its MCP config; the agent asks for the page it needs.

Where each tool looks (OpenCode v2 reads the Claude folder too, so one copy serves both):

* ``AGENTS.md`` — OpenCode; ``CLAUDE.md`` — Claude Code, one line that imports ``AGENTS.md``.
* ``.claude/skills/reflowfy/`` — Claude Code, and OpenCode through its compatibility path.
* ``.opencode/skills/reflowfy/`` — OpenCode only, for ``--agent opencode``.
* ``.mcp.json`` — Claude Code's MCP servers; ``opencode.json`` — OpenCode's.
"""

import json
from dataclasses import dataclass, field
from pathlib import Path
import os
from urllib.parse import urlsplit, urlunsplit
from typing import Any, Dict, List, Optional, Tuple, cast

from reflowfy.core.text_file import write_file
from reflowfy.observability.logging import get_logger

__all__ = [
    "AGENT_CHOICES",
    "ENV_URL",
    "InstallResult",
    "MCP_SERVER_NAME",
    "mcp_url",
    "resolve_docs_url",
    "install",
    "mcp_entries",
    "skill_dirs",
    "skill_files",
]

logger = get_logger(__name__)

CONTENT_DIR = Path(__file__).parent / "content"

AGENT_CHOICES: Tuple[str, ...] = ("claude", "opencode", "both")

#: The reflowfy-docs server's base address when ``--docs-url`` is not given.
ENV_URL = "REFLOWFY_DOCS_URL"

#: The MCP server's name in the project's config. Not ``memory``: Claude Code reserves it.
MCP_SERVER_NAME = "reflowfy-docs"

#: Written to ``CLAUDE.md`` so Claude Code reads the one ``AGENTS.md``.
CLAUDE_MD = "@AGENTS.md\n"

SKILL_NAME = "reflowfy"


def resolve_docs_url(url: Optional[str] = None) -> Optional[str]:
    """The docs server's address: the argument, else ``REFLOWFY_DOCS_URL``; never ``/mcp``.
    ``ValueError`` for one an MCP client cannot open."""
    chosen = (url or os.environ.get(ENV_URL, "")).strip()
    if not chosen:
        return None
    # On the path only: "…/mcp?x=1" kept its query and became "…/mcp?x=1/mcp".
    parts = urlsplit(chosen)
    if parts.scheme not in ("http", "https") or not parts.hostname:
        raise ValueError(
            f"The docs address (--docs-url or {ENV_URL}) must be a full URL, "
            "e.g. https://reflowfy-docs.example.com"
        )
    path = parts.path.rstrip("/").removesuffix("/mcp").rstrip("/")
    return urlunsplit(parts._replace(path=path))


def mcp_url(url: str) -> str:
    """The MCP endpoint of the docs server at ``url``: ``/mcp`` on its path, query kept."""
    parts = urlsplit(url)
    return urlunsplit(parts._replace(path=parts.path.rstrip("/") + "/mcp"))


def render(text: str) -> str:
    """Fill the ``{{version}}`` placeholder with the installed reflowfy version."""
    from reflowfy import __version__

    return text.replace("{{version}}", __version__)


def _read(relative: str) -> str:
    return render((CONTENT_DIR / relative).read_text(encoding="utf-8"))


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
    #: The docs server written into the MCP config; None when no address was known.
    docs_url: Optional[str] = None
    #: Every MCP config this install touched now holds the entry for ``docs_url``.
    docs_mcp: bool = False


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
    write_file(path, text)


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


def mcp_entries(url: str) -> Dict[str, Any]:
    """The ``reflowfy-docs`` server entry for each tool's config: ``{"claude": …, "opencode": …}``."""
    mcp = mcp_url(url)
    return {
        "claude": {"type": "http", "url": mcp},
        "opencode": {"type": "remote", "url": mcp, "enabled": True},
    }


def _write_mcp(
    target: Path,
    relative: str,
    servers_key: str,
    entry: Dict[str, Any],
    skeleton: Dict[str, Any],
    result: InstallResult,
    force: bool,
) -> bool:
    """Add the ``reflowfy-docs`` entry to a JSON config, keeping everything else in it.

    True when the config now holds this entry (written, or already there): False when it was
    unreadable, or a different ``reflowfy-docs`` entry was kept (no ``force``)."""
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
            return False
    servers: Dict[str, Any] = dict(config.get(servers_key) or {})
    if servers.get(MCP_SERVER_NAME) == entry:
        return True  # already this server: nothing to write, nothing kept
    if MCP_SERVER_NAME in servers and not force:
        result.kept.append(f"{relative} ({MCP_SERVER_NAME})")
        return False
    servers[MCP_SERVER_NAME] = entry
    config[servers_key] = servers
    _write(target, relative, json.dumps(config, indent=2) + "\n", result, overwrite=True)
    return True


def install(
    target: Path,
    agent: str = "both",
    force: bool = False,
    docs_url: Optional[str] = None,
) -> InstallResult:
    """Write the agent context into the project at ``target``.

    The skill folder belongs to reflowfy: it is rewritten every time, so an upgrade
    refreshes it, and a file in it that this version does not ship is removed.
    ``AGENTS.md`` and ``CLAUDE.md`` are the project's own: they are written only when
    missing, unless ``force``. ``agent`` is ``claude``, ``opencode`` or ``both``.

    The agents read the documentation from the reflowfy-docs server at ``docs_url`` (else
    ``REFLOWFY_DOCS_URL``): its ``/mcp`` is added to ``.mcp.json`` / ``opencode.json`` beside
    what is there, and an existing ``reflowfy-docs`` entry is kept unless ``force``. With no
    address no entry is written (``InstallResult.docs_url`` is None): the caller says so.
    """
    folders = skill_dirs(agent)
    url = resolve_docs_url(docs_url)
    entries = mcp_entries(url) if url else {}
    result = InstallResult(docs_url=url)
    _write(target, "AGENTS.md", _read("AGENTS.md"), result, overwrite=force)
    if agent != "opencode":
        _write(target, "CLAUDE.md", CLAUDE_MD, result, overwrite=force)
    files = skill_files()
    for folder in folders:
        for name, text in files.items():
            _write(target, f"{folder}/{name}", text, result, overwrite=True)
        _remove_stale(target, folder, list(files), result)
    pointed: List[bool] = []
    if entries and agent in ("claude", "both"):
        pointed.append(
            _write_mcp(target, ".mcp.json", "mcpServers", entries["claude"], {}, result, force)
        )
    if entries and agent in ("opencode", "both"):
        skeleton = {"$schema": "https://opencode.ai/config.json"}
        pointed.append(
            _write_mcp(target, "opencode.json", "mcp", entries["opencode"], skeleton, result, force)
        )
    result.docs_mcp = bool(pointed) and all(pointed)
    counts = {
        "agent_target": agent,
        "docs_mcp": result.docs_mcp,
        "files_created": len(result.created),
        "files_updated": len(result.updated),
        "files_kept": len(result.kept),
        "files_removed": len(result.removed),
        "files_unreadable": len(result.unreadable),
    }
    logger.info("agent_context_installed", extra=counts)
    return result
