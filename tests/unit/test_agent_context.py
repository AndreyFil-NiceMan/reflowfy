"""The agent context reflowfy ships: the skill, AGENTS.md, ``reflowfy docs`` and ``skill install``."""

import ast
import re
from pathlib import Path
from typing import Any, Dict, List, Tuple

import pytest
from typer.testing import CliRunner

import reflowfy
from reflowfy import agent
from reflowfy.cli.main import app

runner = CliRunner()

RUNNABLE = "# example: runs as-is"


def _python_blocks() -> List[Tuple[str, int, str]]:
    """Every ```python block in the shipped Markdown: (topic, number, code)."""
    blocks: List[Tuple[str, int, str]] = []
    for topic in [agent.OVERVIEW, *agent.TOPICS]:
        text = agent.topic_text(topic)
        for number, match in enumerate(re.finditer(r"```python\n(.*?)```", text, re.S)):
            blocks.append((topic, number, match.group(1)))
    return blocks


BLOCKS = _python_blocks()
RUNNABLE_BLOCKS = [b for b in BLOCKS if b[2].startswith(RUNNABLE)]
BLOCK_IDS = [f"{topic}-{number}" for topic, number, _ in BLOCKS]
RUNNABLE_IDS = [f"{topic}-{number}" for topic, number, _ in RUNNABLE_BLOCKS]


class TestContent:
    def test_every_topic_has_a_reference_file_and_nothing_else_is_there(self) -> None:
        shipped = {p.stem for p in (agent.CONTENT_DIR / "references").glob("*.md")}
        assert shipped == set(agent.TOPICS)

    def test_the_skill_names_itself_and_has_only_portable_frontmatter(self) -> None:
        text = agent.topic_text(agent.OVERVIEW)
        front = re.match(r"---\n(.*?)\n---\n", text, re.S)
        assert front is not None
        keys = [line.split(":", 1)[0] for line in front.group(1).splitlines()]
        # Claude Code and OpenCode both read these two; anything else is tool-specific.
        assert keys == ["name", "description"]
        assert "name: reflowfy\n" in text

    def test_the_version_placeholder_is_filled_everywhere(self) -> None:
        for topic in [agent.OVERVIEW, *agent.TOPICS]:
            assert "{{version}}" not in agent.topic_text(topic)
        assert f"reflowfy {reflowfy.__version__}" in agent.topic_text(agent.OVERVIEW)

    def test_the_skill_routes_to_every_reference_and_only_real_ones(self) -> None:
        text = agent.topic_text(agent.OVERVIEW)
        linked = set(re.findall(r"`references/([a-z]+)\.md`", text))
        assert linked == set(agent.TOPICS)

    def test_an_unknown_topic_is_refused_with_the_list(self) -> None:
        with pytest.raises(agent.UnknownTopic, match="Topics: overview, pipeline"):
            agent.topic_text("nope")

    @pytest.mark.parametrize("topic,number,code", BLOCKS, ids=BLOCK_IDS)
    def test_every_python_block_parses(self, topic: str, number: int, code: str) -> None:
        ast.parse(code)

    @pytest.mark.parametrize("topic,number,code", BLOCKS, ids=BLOCK_IDS)
    def test_every_name_imported_from_reflowfy_exists(
        self, topic: str, number: int, code: str
    ) -> None:
        for node in ast.walk(ast.parse(code)):
            if isinstance(node, ast.ImportFrom) and node.module == "reflowfy":
                for alias in node.names:
                    assert hasattr(reflowfy, alias.name), f"{topic}: reflowfy.{alias.name}"

    @pytest.mark.parametrize("topic,number,code", RUNNABLE_BLOCKS, ids=RUNNABLE_IDS)
    def test_the_runnable_examples_run(self, topic: str, number: int, code: str) -> None:
        namespace: Dict[str, Any] = {"__name__": f"agent_example_{topic}_{number}"}
        exec(compile(code, f"<{topic}.md block {number}>", "exec"), namespace)

    def test_there_are_runnable_examples_in_the_main_references(self) -> None:
        topics = {b[0] for b in RUNNABLE_BLOCKS}
        assert {"pipeline", "sources", "transformations", "destinations", "testing"} <= topics


class TestInstall:
    def test_both_writes_one_skill_and_the_two_instruction_files(self, tmp_path: Path) -> None:
        result = agent.install(tmp_path, "both")
        assert (tmp_path / "AGENTS.md").read_text().startswith("# Reflowfy project")
        assert (tmp_path / "CLAUDE.md").read_text() == "@AGENTS.md\n"
        skill = tmp_path / ".claude/skills/reflowfy"
        assert (skill / "SKILL.md").is_file()
        assert {p.stem for p in (skill / "references").glob("*.md")} == set(agent.TOPICS)
        assert not (tmp_path / ".opencode").exists()
        assert len(result.created) == 2 + 1 + len(agent.TOPICS)
        assert result.updated == [] and result.kept == []

    def test_claude_writes_the_same_as_both(self, tmp_path: Path) -> None:
        agent.install(tmp_path, "claude")
        assert (tmp_path / ".claude/skills/reflowfy/SKILL.md").is_file()
        assert (tmp_path / "CLAUDE.md").is_file()

    def test_opencode_writes_its_own_folder_and_no_claude_files(self, tmp_path: Path) -> None:
        agent.install(tmp_path, "opencode")
        assert (tmp_path / ".opencode/skills/reflowfy/SKILL.md").is_file()
        assert (tmp_path / "AGENTS.md").is_file()
        assert not (tmp_path / "CLAUDE.md").exists()
        assert not (tmp_path / ".claude").exists()

    def test_an_unknown_agent_is_refused(self, tmp_path: Path) -> None:
        with pytest.raises(ValueError, match="claude, opencode, both"):
            agent.install(tmp_path, "emacs")

    def test_the_skill_is_refreshed_but_the_project_files_are_kept(self, tmp_path: Path) -> None:
        agent.install(tmp_path, "both")
        (tmp_path / "AGENTS.md").write_text("mine\n")
        (tmp_path / "CLAUDE.md").write_text("mine too\n")
        stale = tmp_path / ".claude/skills/reflowfy/references/testing.md"
        stale.write_text("old")

        result = agent.install(tmp_path, "both")

        assert stale.read_text() == agent.topic_text("testing")
        assert result.updated == [".claude/skills/reflowfy/references/testing.md"]
        assert result.kept == ["AGENTS.md", "CLAUDE.md"]
        assert (tmp_path / "AGENTS.md").read_text() == "mine\n"

    def test_a_second_run_changes_nothing(self, tmp_path: Path) -> None:
        agent.install(tmp_path, "both")
        agent.install(tmp_path, "both")
        again = agent.install(tmp_path, "both", force=True)
        assert again.created == [] and again.updated == []

    def test_force_overwrites_the_project_files(self, tmp_path: Path) -> None:
        (tmp_path / "AGENTS.md").write_text("mine\n")
        result = agent.install(tmp_path, "opencode", force=True)
        assert "AGENTS.md" in result.updated
        assert (tmp_path / "AGENTS.md").read_text().startswith("# Reflowfy project")


class TestCommands:
    def test_docs_lists_the_topics(self) -> None:
        out = runner.invoke(app, ["docs"]).output
        for topic in [agent.OVERVIEW, *agent.TOPICS]:
            assert topic in out

    def test_docs_prints_a_topic_verbatim(self) -> None:
        result = runner.invoke(app, ["docs", "destinations"])
        assert result.exit_code == 0
        assert "[field]" not in result.output  # no rich markup eating brackets
        assert "`{field}` and `{data.region}`" in result.output

    def test_docs_overview_prints_the_skill(self) -> None:
        assert "name: reflowfy" in runner.invoke(app, ["docs", "overview"]).output

    def test_docs_unknown_topic_exits_2(self) -> None:
        result = runner.invoke(app, ["docs", "nope"])
        assert result.exit_code == 2
        assert "unknown topic 'nope'" in result.output

    def test_skill_install_writes_and_reports(self, tmp_path: Path) -> None:
        result = runner.invoke(app, ["skill", "install", str(tmp_path), "--agent", "opencode"])
        assert result.exit_code == 0, result.output
        assert "Created .opencode/skills/reflowfy/SKILL.md" in result.output
        again = runner.invoke(app, ["skill", "install", str(tmp_path), "--agent", "opencode"])
        assert "AGENTS.md already exists, kept" in again.output

    def test_skill_install_says_what_it_refreshed(self, tmp_path: Path) -> None:
        runner.invoke(app, ["skill", "install", str(tmp_path)])
        (tmp_path / ".claude/skills/reflowfy/SKILL.md").write_text("old")
        out = runner.invoke(app, ["skill", "install", str(tmp_path)]).output
        assert "Updated .claude/skills/reflowfy/SKILL.md" in out

    def test_installing_logs_counts_under_names_logging_allows(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        # 'created' is a LogRecord attribute: using it as an extra key raises KeyError.
        with caplog.at_level("INFO"):
            agent.install(tmp_path, "both")
        record = next(r for r in caplog.records if r.getMessage() == "agent_context_installed")
        assert getattr(record, "files_created") == 3 + len(agent.TOPICS)

    def test_skill_install_rejects_a_bad_agent_and_a_missing_folder(self, tmp_path: Path) -> None:
        bad = runner.invoke(app, ["skill", "install", str(tmp_path), "--agent", "emacs"])
        assert bad.exit_code == 2 and "--agent must be one of" in bad.output
        missing = runner.invoke(app, ["skill", "install", str(tmp_path / "nope")])
        assert missing.exit_code == 2 and "is not a directory" in missing.output

    def test_init_writes_the_agent_context_by_default(self, tmp_path: Path) -> None:
        result = runner.invoke(app, ["init", str(tmp_path), "--name", "demo", "--no-lock"])
        assert result.exit_code == 0, result.output
        assert (tmp_path / ".claude/skills/reflowfy/SKILL.md").is_file()
        assert (tmp_path / "AGENTS.md").is_file()

    def test_init_agent_none_skips_it_and_a_bad_value_is_refused(self, tmp_path: Path) -> None:
        none = runner.invoke(
            app, ["init", str(tmp_path / "a"), "--name", "demo", "--no-lock", "--agent", "none"]
        )
        assert none.exit_code == 0
        assert not (tmp_path / "a/AGENTS.md").exists()
        bad = runner.invoke(
            app, ["init", str(tmp_path / "b"), "--name", "demo", "--no-lock", "--agent", "emacs"]
        )
        assert bad.exit_code == 2 and "--agent must be one of" in bad.output
