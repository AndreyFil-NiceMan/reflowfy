"""The agent context reflowfy ships: the skill, AGENTS.md and ``skill install``.

The documentation pages are not in the package: agents read them from the reflowfy-docs server
over MCP. Their code blocks, and that the skill routes only to real pages, are checked in the
reflowfy-docs repository against the installed reflowfy.
"""

import ast
import json
import re
import textwrap
from pathlib import Path
from typing import List, Tuple

import pytest
from typer.testing import CliRunner

import reflowfy
from reflowfy import agent
from reflowfy.cli.main import app

runner = CliRunner()

URL = "https://docs.example.com"
ENTRY_CLAUDE = {"type": "http", "url": f"{URL}/mcp"}
ENTRY_OPENCODE = {"type": "remote", "url": f"{URL}/mcp", "enabled": True}


@pytest.fixture(autouse=True)
def _no_docs_url_from_the_shell(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(agent.ENV_URL, raising=False)


def _shipped() -> List[Tuple[str, str]]:
    return [(name, text) for name, text in agent.skill_files().items()] + [
        ("AGENTS.md", agent.render((agent.CONTENT_DIR / "AGENTS.md").read_text()))
    ]


def _python_blocks() -> List[Tuple[str, int, str]]:
    return [
        (name, number, textwrap.dedent(match.group(1)))
        for name, text in _shipped()
        for number, match in enumerate(re.finditer(r"```python\n(.*?)```", text, re.S))
    ]


class TestContent:
    def test_the_package_ships_the_skill_and_the_instructions_only(self) -> None:
        shipped = sorted(p.name for p in agent.CONTENT_DIR.iterdir())
        assert shipped == ["AGENTS.md", "SKILL.md"]
        assert list(agent.skill_files()) == ["SKILL.md"]

    def test_the_skill_names_itself_and_has_only_portable_frontmatter(self) -> None:
        text = agent.skill_files()["SKILL.md"]
        front = re.match(r"---\n(.*?)\n---\n", text, re.S)
        assert front is not None
        keys = [line.split(":", 1)[0] for line in front.group(1).splitlines()]
        # Claude Code and OpenCode both read these two; anything else is tool-specific.
        assert keys == ["name", "description"]
        assert "name: reflowfy\n" in text

    def test_the_version_placeholder_is_filled_everywhere(self) -> None:
        for _, text in _shipped():
            assert "{{version}}" not in text
        assert f"reflowfy {reflowfy.__version__}" in agent.skill_files()["SKILL.md"]

    def test_the_docs_are_read_only_through_the_mcp_server(self) -> None:
        for name, text in _shipped():
            assert "reflowfy docs" not in text, name  # the command is gone
            assert "reflowfy mcp" not in text, name
            assert "get_page" in text or "search_docs" in text, name
            assert "skill install --docs-url" in text, name  # what to do without the tools

    def test_the_skill_knows_init_writes_a_gitignore(self) -> None:
        # init writes one: an agent told otherwise adds or overwrites it.
        skill = (agent.CONTENT_DIR / "SKILL.md").read_text()
        assert "has no `.gitignore`" not in skill and "`.gitignore` keeps `.env`" in skill

    def test_every_name_imported_from_reflowfy_exists(self) -> None:
        for name, number, code in _python_blocks():
            for node in ast.walk(ast.parse(code)):
                if isinstance(node, ast.ImportFrom) and node.module == "reflowfy":
                    for alias in node.names:
                        assert hasattr(reflowfy, alias.name), f"{name} #{number}: {alias.name}"


class TestDocsUrl:
    def test_the_argument_wins_over_the_environment_and_mcp_is_dropped(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        assert agent.resolve_docs_url(None) is None
        assert agent.resolve_docs_url(" https://a.example/ ") == "https://a.example"
        assert agent.resolve_docs_url("https://a.example/mcp") == "https://a.example"
        monkeypatch.setenv(agent.ENV_URL, "https://env.example/mcp/")
        assert agent.resolve_docs_url(None) == "https://env.example"
        assert agent.resolve_docs_url("https://a.example") == "https://a.example"

    def test_a_query_stays_after_the_mcp_path(self) -> None:
        # "…/mcp?x=1" became "…/mcp?x=1/mcp".
        base = agent.resolve_docs_url("https://a.example/docs/mcp?x=1")
        assert base == "https://a.example/docs?x=1"
        assert agent.mcp_url(base) == "https://a.example/docs/mcp?x=1"
        assert agent.mcp_entries(base)["claude"]["url"] == "https://a.example/docs/mcp?x=1"
        assert agent.resolve_docs_url("   ") is None

    @pytest.mark.parametrize("url", ["docs.internal", "docs.internal:8080/mcp", "/mcp", "https://"])
    @pytest.mark.parametrize("command", ["init", "install"])
    @pytest.mark.parametrize("how", ["option", "env"])
    def test_an_address_no_agent_can_open_is_refused_with_nothing_written(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, url: str, command: str, how: str
    ) -> None:
        from typer.testing import CliRunner

        from reflowfy.cli.main import app

        args = ["init", str(tmp_path), "--no-lock"]
        if command == "install":
            args = ["skill", "install", str(tmp_path)]
        if how == "option":
            args += ["--docs-url", url]
        else:
            monkeypatch.setenv(agent.ENV_URL, url)
        result = CliRunner().invoke(app, args)
        assert result.exit_code == 2 and "must be a full URL" in result.output, result.output
        assert list(tmp_path.iterdir()) == []

    def test_init_without_agents_does_not_ask_for_an_address(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from typer.testing import CliRunner

        from reflowfy.cli.main import app

        monkeypatch.setenv(agent.ENV_URL, "docs.internal")
        args = ["init", str(tmp_path), "--no-lock", "--agent", "none"]
        assert CliRunner().invoke(app, args).exit_code == 0

    def test_the_cli_masks_a_credential_in_the_address_and_warns(self, tmp_path: Path) -> None:
        from typer.testing import CliRunner

        from reflowfy.cli.main import app

        result = CliRunner().invoke(
            app,
            [
                "skill",
                "install",
                str(tmp_path),
                "--agent",
                "claude",
                "--docs-url",
                "http://user:pw123@docs.example/mcp?token=QTOKEN",
            ],
        )
        assert result.exit_code == 0, result.output
        assert "pw123" not in result.output and "QTOKEN" not in result.output
        assert "carries a credential" in result.output
        assert "http://user:***@docs.example/mcp?token=***" in result.output
        written = (tmp_path / ".mcp.json").read_text()
        assert "http://user:pw123@docs.example/mcp?token=QTOKEN" in written


class TestInstall:
    def test_both_writes_the_skill_the_instructions_and_both_mcp_configs(
        self, tmp_path: Path
    ) -> None:
        result = agent.install(tmp_path, "both", docs_url=URL)
        assert (tmp_path / "AGENTS.md").read_text().startswith("# Reflowfy project")
        assert (tmp_path / "CLAUDE.md").read_text() == "@AGENTS.md\n"
        skill = tmp_path / ".claude/skills/reflowfy"
        assert [p.name for p in skill.iterdir()] == ["SKILL.md"]  # no pages copied
        assert not (tmp_path / ".opencode").exists()
        claude = json.loads((tmp_path / ".mcp.json").read_text())
        assert claude == {"mcpServers": {"reflowfy-docs": ENTRY_CLAUDE}}
        opencode = json.loads((tmp_path / "opencode.json").read_text())
        assert opencode["$schema"] == "https://opencode.ai/config.json"
        assert opencode["mcp"]["reflowfy-docs"] == ENTRY_OPENCODE
        assert sorted(result.created) == sorted(
            [
                ".claude/skills/reflowfy/SKILL.md",
                ".mcp.json",
                "AGENTS.md",
                "CLAUDE.md",
                "opencode.json",
            ]
        )
        assert result.updated == [] and result.kept == [] and result.removed == []
        assert result.docs_url == URL

    def test_the_address_comes_from_the_environment(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv(agent.ENV_URL, f"{URL}/")
        agent.install(tmp_path, "claude")
        assert json.loads((tmp_path / ".mcp.json").read_text())["mcpServers"]["reflowfy-docs"] == (
            ENTRY_CLAUDE
        )

    def test_without_an_address_no_mcp_config_is_written(self, tmp_path: Path) -> None:
        result = agent.install(tmp_path, "both")
        assert result.docs_url is None
        assert (tmp_path / ".claude/skills/reflowfy/SKILL.md").is_file()
        assert not (tmp_path / ".mcp.json").exists() and not (tmp_path / "opencode.json").exists()

    def test_an_old_local_entry_is_replaced_only_when_forced(self, tmp_path: Path) -> None:
        # What earlier releases wrote: `reflowfy mcp`, a command that no longer exists.
        old = {"type": "stdio", "command": "uv", "args": ["run", "--quiet", "reflowfy", "mcp"]}
        (tmp_path / ".mcp.json").write_text(
            json.dumps({"mcpServers": {"other": {"command": "x"}, "reflowfy-docs": old}, "x": 1})
        )
        kept = agent.install(tmp_path, "claude", docs_url=URL)
        assert ".mcp.json (reflowfy-docs)" in kept.kept and not kept.docs_mcp
        assert agent.install(tmp_path, "claude", force=True, docs_url=URL).docs_mcp
        config = json.loads((tmp_path / ".mcp.json").read_text())
        assert config["x"] == 1 and config["mcpServers"]["other"] == {"command": "x"}
        assert config["mcpServers"]["reflowfy-docs"] == ENTRY_CLAUDE

    def test_the_entry_joins_an_existing_config(self, tmp_path: Path) -> None:
        (tmp_path / ".mcp.json").write_text(
            json.dumps({"mcpServers": {"other": {"command": "x"}}, "extra": 1})
        )
        result = agent.install(tmp_path, "claude", docs_url=URL)
        config = json.loads((tmp_path / ".mcp.json").read_text())
        assert config["extra"] == 1 and set(config["mcpServers"]) == {"other", "reflowfy-docs"}
        assert ".mcp.json" in result.updated

    @pytest.mark.parametrize(
        "content,why",
        [("{not json", "Expecting"), ("[1]", "not a JSON object"), ('{"mcp": 3}', "'mcp' is not")],
    )
    def test_a_config_that_is_not_json_is_left_alone(
        self, tmp_path: Path, content: str, why: str
    ) -> None:
        (tmp_path / "opencode.json").write_text(content)
        result = agent.install(tmp_path, "opencode", docs_url=URL)
        assert (tmp_path / "opencode.json").read_text() == content
        assert len(result.unreadable) == 1 and why in result.unreadable[0]

    def test_claude_writes_the_same_as_both(self, tmp_path: Path) -> None:
        agent.install(tmp_path, "claude", docs_url=URL)
        assert (tmp_path / ".claude/skills/reflowfy/SKILL.md").is_file()
        assert (tmp_path / "CLAUDE.md").is_file() and (tmp_path / ".mcp.json").is_file()
        assert not (tmp_path / "opencode.json").exists()

    def test_opencode_writes_its_own_folder_and_no_claude_files(self, tmp_path: Path) -> None:
        agent.install(tmp_path, "opencode", docs_url=URL)
        assert (tmp_path / ".opencode/skills/reflowfy/SKILL.md").is_file()
        assert (tmp_path / "AGENTS.md").is_file() and (tmp_path / "opencode.json").is_file()
        assert not (tmp_path / "CLAUDE.md").exists()
        assert not (tmp_path / ".claude").exists() and not (tmp_path / ".mcp.json").exists()

    def test_an_unknown_agent_is_refused(self, tmp_path: Path) -> None:
        with pytest.raises(ValueError, match="claude, opencode, both"):
            agent.install(tmp_path, "emacs")

    def test_the_skill_is_refreshed_but_the_project_files_are_kept(self, tmp_path: Path) -> None:
        agent.install(tmp_path, "both", docs_url=URL)
        (tmp_path / "AGENTS.md").write_text("mine\n")
        (tmp_path / "CLAUDE.md").write_text("mine too\n")
        skill = tmp_path / ".claude/skills/reflowfy/SKILL.md"
        skill.write_text("old")

        result = agent.install(tmp_path, "both", docs_url=URL)

        assert skill.read_text() == agent.skill_files()["SKILL.md"]
        assert result.updated == [".claude/skills/reflowfy/SKILL.md"]
        # The MCP entries already name this server: nothing to keep or warn about.
        assert result.kept == ["AGENTS.md", "CLAUDE.md"]
        assert (tmp_path / "AGENTS.md").read_text() == "mine\n"

    def test_pages_an_older_version_copied_are_removed(self, tmp_path: Path) -> None:
        skill = tmp_path / ".opencode/skills/reflowfy"
        (skill / "references").mkdir(parents=True)
        (skill / "references/pipeline.md").write_text("the first release's hand-written text")
        (skill / "docs/operations").mkdir(parents=True)
        (skill / "docs/operations/retries.md").write_text("the previous release's copied page")

        result = agent.install(tmp_path, "opencode")

        assert result.removed == [
            ".opencode/skills/reflowfy/docs/operations/retries.md",
            ".opencode/skills/reflowfy/references/pipeline.md",
        ]
        assert [p.name for p in skill.iterdir()] == ["SKILL.md"]

    def test_a_second_run_changes_nothing(self, tmp_path: Path) -> None:
        agent.install(tmp_path, "both", docs_url=URL)
        agent.install(tmp_path, "both", docs_url=URL)
        rerun = agent.install(tmp_path, "both", docs_url=URL)
        assert rerun.kept == ["AGENTS.md", "CLAUDE.md"]  # the MCP entries are already right
        again = agent.install(tmp_path, "both", force=True, docs_url=URL)
        assert again.created == [] and again.updated == [] and again.removed == []

    def test_force_overwrites_the_project_files(self, tmp_path: Path) -> None:
        (tmp_path / "AGENTS.md").write_text("mine\n")
        result = agent.install(tmp_path, "opencode", force=True)
        assert "AGENTS.md" in result.updated
        assert (tmp_path / "AGENTS.md").read_text().startswith("# Reflowfy project")

    def test_installing_logs_counts_under_names_logging_allows(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        # 'created' is a LogRecord attribute: using it as an extra key raises KeyError.
        with caplog.at_level("INFO"):
            agent.install(tmp_path, "both", docs_url=URL)
            (tmp_path / "b").mkdir()
            agent.install(tmp_path / "b", "claude")
            agent.install(tmp_path, "claude", docs_url=URL)  # same server: already right
            # A different entry is kept: this install pointed no config at its server.
            agent.install(tmp_path, "claude", docs_url="https://other.example")
            (tmp_path / "c").mkdir()
            (tmp_path / "c" / ".mcp.json").write_text("{oops")
            agent.install(tmp_path / "c", "claude", docs_url=URL)
        records = [r for r in caplog.records if r.getMessage() == "agent_context_installed"]
        assert [getattr(r, "files_created") for r in records] == [5, 3, 0, 0, 3]
        assert [getattr(r, "docs_mcp") for r in records] == [True, False, True, False, False]
        assert all(getattr(r, "files_removed") == 0 for r in records)


class TestCommands:
    def test_the_local_docs_commands_are_gone(self) -> None:
        for command in (["docs"], ["mcp"]):
            assert runner.invoke(app, command).exit_code == 2

    def test_skill_install_writes_and_reports(self, tmp_path: Path) -> None:
        args = ["skill", "install", str(tmp_path), "--agent", "opencode", "--docs-url", URL]
        result = runner.invoke(app, args)
        assert result.exit_code == 0, result.output
        assert "Created .opencode/skills/reflowfy/SKILL.md" in result.output
        assert f"Docs: {URL}/mcp" in result.output
        again = runner.invoke(app, args)
        assert "AGENTS.md already exists, kept" in again.output

    def test_skill_install_without_an_address_says_how_to_add_one(self, tmp_path: Path) -> None:
        result = runner.invoke(app, ["skill", "install", str(tmp_path)])
        assert result.exit_code == 0, result.output
        assert "No docs server" in result.output
        assert "--docs-url" in result.output and agent.ENV_URL in result.output
        assert not (tmp_path / ".mcp.json").exists()

    def test_skill_install_takes_the_address_from_the_environment(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv(agent.ENV_URL, "https://env.example.com/mcp")
        out = runner.invoke(app, ["skill", "install", str(tmp_path), "--agent", "claude"]).output
        assert "Docs: https://env.example.com/mcp" in out

    def test_skill_install_says_what_it_refreshed(self, tmp_path: Path) -> None:
        runner.invoke(app, ["skill", "install", str(tmp_path)])
        (tmp_path / ".claude/skills/reflowfy/SKILL.md").write_text("old")
        out = runner.invoke(app, ["skill", "install", str(tmp_path)]).output
        assert "Updated .claude/skills/reflowfy/SKILL.md" in out
        (tmp_path / ".claude/skills/reflowfy/references").mkdir()
        (tmp_path / ".claude/skills/reflowfy/references/testing.md").write_text("old")
        out = runner.invoke(app, ["skill", "install", str(tmp_path)]).output
        assert "Removed .claude/skills/reflowfy/references/testing.md (no longer shipped)" in out

    def test_skill_install_rejects_a_bad_agent_a_missing_folder_and_the_old_docs_option(
        self, tmp_path: Path
    ) -> None:
        bad = runner.invoke(app, ["skill", "install", str(tmp_path), "--agent", "emacs"])
        assert bad.exit_code == 2 and "--agent must be one of" in bad.output
        missing = runner.invoke(app, ["skill", "install", str(tmp_path / "nope")])
        assert missing.exit_code == 2 and "is not a directory" in missing.output
        old = runner.invoke(app, ["skill", "install", str(tmp_path), "--docs", "local"])
        assert old.exit_code == 2

    def test_skill_install_reports_a_config_it_could_not_read(self, tmp_path: Path) -> None:
        (tmp_path / ".mcp.json").write_text("{oops")
        args = ["skill", "install", str(tmp_path), "--agent", "claude", "--docs-url", URL]
        out = runner.invoke(app, args).output
        assert "not valid JSON, left alone" in out
        assert f"Not pointed at {URL}/mcp" in out and "Docs:" not in out

    def test_skill_install_does_not_claim_a_server_it_did_not_write(self, tmp_path: Path) -> None:
        # A kept entry for another server: the project still reads that one.
        other = {"type": "http", "url": "https://old.example.com/mcp"}
        (tmp_path / ".mcp.json").write_text(json.dumps({"mcpServers": {"reflowfy-docs": other}}))
        args = ["skill", "install", str(tmp_path), "--agent", "claude", "--docs-url", URL]
        out = runner.invoke(app, args).output
        assert ".mcp.json (reflowfy-docs) already exists, kept" in out
        assert f"Not pointed at {URL}/mcp" in out and "Docs:" not in out
        forced = runner.invoke(app, [*args, "--force"]).output
        assert f"Docs: {URL}/mcp" in forced and "Not pointed" not in forced

    def test_init_writes_the_agent_context_and_the_docs_server(self, tmp_path: Path) -> None:
        result = runner.invoke(
            app, ["init", str(tmp_path), "--name", "demo", "--no-lock", "--docs-url", URL]
        )
        assert result.exit_code == 0, result.output
        assert (tmp_path / ".claude/skills/reflowfy/SKILL.md").is_file()
        assert (tmp_path / "AGENTS.md").is_file()
        assert json.loads((tmp_path / ".mcp.json").read_text())["mcpServers"]["reflowfy-docs"] == (
            ENTRY_CLAUDE
        )
        entry = json.loads((tmp_path / "opencode.json").read_text())["mcp"]["reflowfy-docs"]
        assert entry == ENTRY_OPENCODE

    def test_init_without_an_address_still_succeeds_and_says_so(self, tmp_path: Path) -> None:
        result = runner.invoke(app, ["init", str(tmp_path), "--name", "demo", "--no-lock"])
        assert result.exit_code == 0, result.output
        assert (tmp_path / "AGENTS.md").is_file() and not (tmp_path / ".mcp.json").exists()
        assert "No docs server" in result.output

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
