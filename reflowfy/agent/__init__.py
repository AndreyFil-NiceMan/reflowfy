"""The context Reflowfy ships for coding agents.

A skill (``SKILL.md``, a router with the rules, plus the documentation site's pages under
``docs/``) and an ``AGENTS.md`` live inside the package as plain Markdown, so an agent with
no network gets the framework's documentation from ``pip install reflowfy`` alone.
``reflowfy docs`` prints it; ``install`` writes it into a project where Claude Code and
OpenCode find it.

The pages are the docs site's own (github.com/AndreyFil-NiceMan/reflowfy-docs), copied in by
``scripts/sync_agent_docs.py`` with a ``manifest.json`` naming the docs commit and each
page's id, title, section and live URL. Never edit them here: change the docs and sync.

Where each tool looks (OpenCode v2 reads the Claude folder too, so one copy serves both):

* ``AGENTS.md`` — OpenCode; ``CLAUDE.md`` — Claude Code, one line that imports ``AGENTS.md``.
* ``.claude/skills/reflowfy/`` — Claude Code, and OpenCode through its compatibility path.
* ``.opencode/skills/reflowfy/`` — OpenCode only, for ``--agent opencode``.
"""

import json
from dataclasses import dataclass, field
from functools import lru_cache
from pathlib import Path
from typing import Any, Dict, List, Tuple

from reflowfy.observability.logging import get_logger

logger = get_logger(__name__)

CONTENT_DIR = Path(__file__).parent / "content"
DOCS_DIR = CONTENT_DIR / "docs"
MANIFEST = DOCS_DIR / "manifest.json"

#: Extra topic: the skill's own router file.
OVERVIEW = "overview"

#: The topic names of the skill's first release (one hand-written file each), kept so
#: ``reflowfy docs pipeline`` and older AGENTS.md files still work. Each is now a page.
ALIASES: Dict[str, str] = {
    "pipeline": "core-concepts/pipelines/abstract-pipeline",
    "sources": "core-concepts/sources",
    "transformations": "core-concepts/transformations",
    "destinations": "core-concepts/destinations",
    "chaining": "operations/chaining",
    "reliability": "operations/retries",
    "testing": "testing/testing-pipelines",
    "operations": "operations/executions",
}

AGENT_CHOICES: Tuple[str, ...] = ("claude", "opencode", "both")

#: Written to ``CLAUDE.md`` so Claude Code reads the one ``AGENTS.md``.
CLAUDE_MD = "@AGENTS.md\n"

SKILL_NAME = "reflowfy"


class UnknownTopic(ValueError):
    """``reflowfy docs`` was asked for a topic that does not exist."""


@dataclass(frozen=True)
class Page:
    """One bundled page of the documentation site."""

    id: str
    title: str
    section: str
    url: str

    @property
    def path(self) -> str:
        """Where the page sits in the skill folder."""
        return f"docs/{self.id}.md"


@lru_cache(maxsize=1)
def _manifest() -> Dict[str, Any]:
    data: Dict[str, Any] = json.loads(MANIFEST.read_text(encoding="utf-8"))
    return data


def pages() -> List[Page]:
    """Every bundled page, in the site's sidebar order."""
    return [
        Page(p["id"], p["title"], p["section"], p["url"]) for p in _manifest()["pages"]
    ]


def docs_commit() -> str:
    """The docs repository commit the bundled pages were copied from."""
    return str(_manifest()["commit"])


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
    by_id = {p.id: p for p in pages()}
    wanted = ALIASES.get(topic, topic).strip("/").removesuffix(".md")
    if wanted in by_id:
        return by_id[wanted]
    tail = [p for p in by_id.values() if p.id.rsplit("/", 1)[-1] == wanted]
    if len(tail) == 1:
        return tail[0]
    if tail:
        names = ", ".join(p.id for p in tail)
        raise UnknownTopic(f"topic '{topic}' is ambiguous: {names}")
    near = [p.id for p in by_id.values() if wanted and wanted in p.id]
    hint = f"Did you mean: {', '.join(near[:5])}? " if near else ""
    raise UnknownTopic(f"unknown topic '{topic}'. {hint}Run `reflowfy docs` to list them.")


def topic_text(topic: str) -> str:
    """The Markdown of one topic (or ``overview``). Raises :class:`UnknownTopic`."""
    if topic == OVERVIEW:
        return _read("SKILL.md")
    return _read(f"{resolve(topic).path}")


def topic_url(topic: str) -> str:
    """The live URL of one topic (the site's home for ``overview``)."""
    if topic == OVERVIEW:
        return str(_manifest()["site"])
    return resolve(topic).url


def skill_files() -> Dict[str, str]:
    """The skill folder's files, keyed by path inside it: ``SKILL.md`` and ``docs/*``."""
    files = {"SKILL.md": _read("SKILL.md")}
    for page in pages():
        files[page.path] = _read(page.path)
    return files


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
    """Delete what an older install left in the skill folder (a page since removed, the
    first release's ``references/``): an agent reading it would get outdated text."""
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


def install(target: Path, agent: str = "both", force: bool = False) -> InstallResult:
    """Write the agent context into the project at ``target``.

    The skill folder belongs to reflowfy: it is rewritten every time, so an upgrade
    refreshes it, and a file in it that this version does not ship is removed.
    ``AGENTS.md`` and ``CLAUDE.md`` are the project's own: they are written only when
    missing, unless ``force``. ``agent`` is ``claude``, ``opencode`` or ``both``.
    """
    folders = skill_dirs(agent)
    result = InstallResult()
    _write(target, "AGENTS.md", _read("AGENTS.md"), result, overwrite=force)
    if agent != "opencode":
        _write(target, "CLAUDE.md", CLAUDE_MD, result, overwrite=force)
    files = skill_files()
    for folder in folders:
        for name, text in files.items():
            _write(target, f"{folder}/{name}", text, result, overwrite=True)
        _remove_stale(target, folder, list(files), result)
    counts = {
        "agent_target": agent,
        "docs_commit": docs_commit(),
        "files_created": len(result.created),
        "files_updated": len(result.updated),
        "files_kept": len(result.kept),
        "files_removed": len(result.removed),
    }
    logger.info("agent_context_installed", extra=counts)
    return result
