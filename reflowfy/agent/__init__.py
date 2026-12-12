"""The context Reflowfy ships for coding agents.

A skill (``SKILL.md`` plus one reference per topic) and an ``AGENTS.md`` live inside the
package as plain Markdown, so an agent with no network gets the framework's documentation
from ``pip install reflowfy`` alone. ``reflowfy docs`` prints it; ``install`` writes it into
a project where Claude Code and OpenCode find it.

Where each tool looks (OpenCode v2 reads the Claude folder too, so one copy serves both):

* ``AGENTS.md`` — OpenCode; ``CLAUDE.md`` — Claude Code, one line that imports ``AGENTS.md``.
* ``.claude/skills/reflowfy/`` — Claude Code, and OpenCode through its compatibility path.
* ``.opencode/skills/reflowfy/`` — OpenCode only, for ``--agent opencode``.
"""

from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, List, Tuple

from reflowfy.observability.logging import get_logger

logger = get_logger(__name__)

CONTENT_DIR = Path(__file__).parent / "content"

#: Reference topics, in reading order, each with a one-line summary for ``reflowfy docs``.
TOPICS: Dict[str, str] = {
    "pipeline": "Class attributes, hooks, parameters, typed runtime_params",
    "sources": "Reading data, splitting work into jobs, custom sources, secrets",
    "transformations": "Steps: batch, per-record, async, options, skipping, validation",
    "destinations": "Kafka, HTTP, fan_out, a destination per record",
    "chaining": "One pipeline starting another, PushPipeline, schedules, lifecycle chaining",
    "reliability": "Retries, dedup, rate limits, pause/cancel/retry, lifecycle hooks",
    "testing": "reflowfy test, reflowfy.testing, fixtures, mocking HTTP",
    "operations": "CLI, HTTP API, metrics, logs, deploy, environment variables",
    "recipes": "A complete worked example: paged API to routed Kafka, daily, deduplicated",
}

#: Extra topic: the skill's own router file.
OVERVIEW = "overview"

AGENT_CHOICES: Tuple[str, ...] = ("claude", "opencode", "both")

#: Written to ``CLAUDE.md`` so Claude Code reads the one ``AGENTS.md``.
CLAUDE_MD = "@AGENTS.md\n"

SKILL_NAME = "reflowfy"


class UnknownTopic(ValueError):
    """``reflowfy docs`` was asked for a topic that does not exist."""


def render(text: str) -> str:
    """Fill the ``{{version}}`` placeholder with the installed reflowfy version."""
    from reflowfy import __version__

    return text.replace("{{version}}", __version__)


def _read(relative: str) -> str:
    return render((CONTENT_DIR / relative).read_text(encoding="utf-8"))


def topic_text(topic: str) -> str:
    """The Markdown of one topic (or ``overview``). Raises :class:`UnknownTopic`."""
    if topic == OVERVIEW:
        return _read("SKILL.md")
    if topic not in TOPICS:
        names = ", ".join([OVERVIEW, *TOPICS])
        raise UnknownTopic(f"unknown topic '{topic}'. Topics: {names}")
    return _read(f"references/{topic}.md")


def skill_files() -> Dict[str, str]:
    """The skill folder's files, keyed by path inside it: ``SKILL.md`` and ``references/*``."""
    files = {"SKILL.md": _read("SKILL.md")}
    for topic in TOPICS:
        files[f"references/{topic}.md"] = _read(f"references/{topic}.md")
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


def install(target: Path, agent: str = "both", force: bool = False) -> InstallResult:
    """Write the agent context into the project at ``target``.

    The skill folder belongs to reflowfy: it is rewritten every time, so an upgrade
    refreshes it. ``AGENTS.md`` and ``CLAUDE.md`` are the project's own: they are written
    only when missing, unless ``force``. ``agent`` is ``claude``, ``opencode`` or ``both``.
    """
    folders = skill_dirs(agent)
    result = InstallResult()
    _write(target, "AGENTS.md", _read("AGENTS.md"), result, overwrite=force)
    if agent != "opencode":
        _write(target, "CLAUDE.md", CLAUDE_MD, result, overwrite=force)
    for folder in folders:
        for name, text in skill_files().items():
            _write(target, f"{folder}/{name}", text, result, overwrite=True)
    logger.info(
        "agent_context_installed",
        extra={
            "agent_target": agent,
            "files_created": len(result.created),
            "files_updated": len(result.updated),
            "files_kept": len(result.kept),
        },
    )
    return result
