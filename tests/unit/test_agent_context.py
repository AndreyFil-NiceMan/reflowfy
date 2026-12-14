"""The agent context reflowfy ships: the skill, AGENTS.md, ``reflowfy docs`` and ``skill install``."""

import ast
import hashlib
import json
import posixpath
import re
import textwrap
from pathlib import Path
from typing import Any, Dict, List, Tuple

import pytest
from typer.testing import CliRunner

import reflowfy
from reflowfy import agent
from reflowfy.agent import library
from reflowfy.cli.main import app

runner = CliRunner()

RUNNABLE = "# example: runs as-is"

#: The copy in the package: what these tests check, whatever cache the machine has.
PACKAGED = library.packaged()
TOPICS = [agent.OVERVIEW, *(p.id for p in PACKAGED.pages)]


@pytest.fixture(autouse=True)
def _packaged_docs(
    tmp_path_factory: pytest.TempPathFactory, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Read the packaged copy: no REFLOWFY_DOCS, an empty cache."""
    monkeypatch.delenv(library.ENV_BUNDLE, raising=False)
    monkeypatch.delenv(library.ENV_URL, raising=False)
    monkeypatch.setenv("XDG_CACHE_HOME", str(tmp_path_factory.mktemp("cache")))


def _python_blocks() -> List[Tuple[str, int, str]]:
    """Every ```python block in the shipped Markdown: (topic, number, code).

    Dedented: a block inside a list item is indented in the Markdown, not in the code.
    """
    blocks: List[Tuple[str, int, str]] = []
    for topic in TOPICS:
        text = agent.topic_text(topic)
        for number, match in enumerate(re.finditer(r"```python\n(.*?)```", text, re.S)):
            blocks.append((topic, number, textwrap.dedent(match.group(1))))
    return blocks


BLOCKS = _python_blocks()
RUNNABLE_BLOCKS = [b for b in BLOCKS if b[2].startswith(RUNNABLE)]
BLOCK_IDS = [f"{topic}-{number}" for topic, number, _ in BLOCKS]
RUNNABLE_IDS = [f"{topic}-{number}" for topic, number, _ in RUNNABLE_BLOCKS]


class TestContent:
    def test_the_bundled_pages_are_the_manifest_s_and_unedited(self) -> None:
        folder = library.PACKAGED_DIR
        manifest = json.loads((folder / "manifest.json").read_text(encoding="utf-8"))
        on_disk = {p.relative_to(folder).as_posix() for p in folder.rglob("*.md")}
        assert on_disk == {f"pages/{p['id']}.md" for p in manifest["pages"]}
        for page in manifest["pages"]:
            text = (folder / "pages" / f"{page['id']}.md").read_text(encoding="utf-8")
            # A page edited here instead of in reflowfy-docs: change the docs and run
            # scripts/sync_agent_docs.py.
            assert hashlib.sha256(text.encode()).hexdigest() == page["sha256"], page["id"]
        assert re.fullmatch(r"[0-9a-f]{40}", manifest["commit"])
        assert manifest["version"] == reflowfy.__version__
        assert agent.docs_commit() == manifest["commit"]
        PACKAGED.verify()

    def test_the_bundle_has_a_search_index_over_every_page(self) -> None:
        sections = json.loads((library.PACKAGED_DIR / "search.json").read_text(encoding="utf-8"))
        assert {s["id"] for s in sections} == {p.id for p in PACKAGED.pages}
        assert PACKAGED.search("kafka message headers")[0]["id"] == "destinations/kafka"

    def test_every_page_names_its_live_url(self) -> None:
        for page in PACKAGED.pages:
            assert page.url == f"https://reflowfy.dev/{page.id}"
            assert f"> Online: {page.url}\n" in agent.topic_text(page.id)

    def test_the_skill_names_itself_and_has_only_portable_frontmatter(self) -> None:
        text = agent.topic_text(agent.OVERVIEW)
        front = re.match(r"---\n(.*?)\n---\n", text, re.S)
        assert front is not None
        keys = [line.split(":", 1)[0] for line in front.group(1).splitlines()]
        # Claude Code and OpenCode both read these two; anything else is tool-specific.
        assert keys == ["name", "description"]
        assert "name: reflowfy\n" in text

    def test_the_version_placeholder_is_filled_everywhere(self) -> None:
        for topic in TOPICS:
            assert "{{version}}" not in agent.topic_text(topic)
        assert f"reflowfy {reflowfy.__version__}" in agent.topic_text(agent.OVERVIEW)

    def test_the_skill_routes_only_to_bundled_pages_and_to_the_main_ones(self) -> None:
        text = agent.topic_text(agent.OVERVIEW)
        rows = [line for line in text.splitlines() if line.startswith("| ") and "---" not in line]
        cells = " ".join(row.rsplit("|", 2)[-2] for row in rows[1:])  # the "Read" column
        linked = set(re.findall(r"`([a-z0-9\-]+(?:/[a-z0-9\-]+)*)`", cells))
        # A group, `sources/<elasticsearch, sql, api, s3>`, names one page per item.
        for folder, items in re.findall(r"`([a-z0-9\-/]+)/<([^>]+)>`", cells):
            linked |= {f"{folder}/{item.strip()}" for item in items.split(",")}
        ids = {p.id for p in PACKAGED.pages}
        assert linked and linked <= ids, linked - ids
        assert set(agent.ALIASES.values()) <= linked
        assert "docs/" not in text and "references/" not in text
        assert "get_page" in text and "reflowfy docs --search" in text

    def test_links_between_pages_resolve_to_bundled_pages(self) -> None:
        ids = {p.id for p in PACKAGED.pages}
        for page in PACKAGED.pages:
            folder = posixpath.dirname(page.id)
            for target in re.findall(r"\]\((?!https?://)([^)\s#]+)\.md", agent.topic_text(page.id)):
                resolved = posixpath.normpath(posixpath.join(folder, target))
                assert resolved in ids, f"{page.id} links to {target}.md"

    def test_the_old_topic_names_still_work(self) -> None:
        for alias, page_id in agent.ALIASES.items():
            assert agent.topic_text(alias) == agent.topic_text(page_id)

    def test_a_page_s_last_part_is_enough_when_it_is_unique(self) -> None:
        assert agent.resolve("retries").id == "operations/retries"
        assert agent.resolve("operations/retries.md").id == "operations/retries"
        with pytest.raises(agent.UnknownTopic, match="ambiguous: sources/api, destinations/api"):
            agent.resolve("api")

    def test_an_unknown_topic_is_refused_with_a_hint(self) -> None:
        with pytest.raises(agent.UnknownTopic, match="Did you mean: operations/retries"):
            agent.topic_text("retri")
        with pytest.raises(agent.UnknownTopic, match="Run `reflowfy docs` to list them"):
            agent.topic_text("nope")

    def test_urls(self) -> None:
        assert agent.topic_url("retries") == "https://reflowfy.dev/operations/retries"
        assert agent.topic_url(agent.OVERVIEW) == "https://reflowfy.dev"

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

    def test_there_are_runnable_examples_in_the_main_pages(self) -> None:
        sections = {b[0].split("/")[0] for b in RUNNABLE_BLOCKS}
        assert {"core-concepts", "testing"} <= sections
        assert len(RUNNABLE_BLOCKS) >= 5


class TestInstall:
    def test_both_writes_the_skill_the_instructions_and_both_mcp_configs(
        self, tmp_path: Path
    ) -> None:
        result = agent.install(tmp_path, "both")
        assert (tmp_path / "AGENTS.md").read_text().startswith("# Reflowfy project")
        assert (tmp_path / "CLAUDE.md").read_text() == "@AGENTS.md\n"
        skill = tmp_path / ".claude/skills/reflowfy"
        assert [p.name for p in skill.iterdir()] == ["SKILL.md"]  # no pages copied
        assert not (tmp_path / ".opencode").exists()
        claude = json.loads((tmp_path / ".mcp.json").read_text())
        assert claude == {
            "mcpServers": {
                "reflowfy-docs": {"type": "stdio", "command": "reflowfy", "args": ["mcp"]}
            }
        }
        opencode = json.loads((tmp_path / "opencode.json").read_text())
        assert opencode["$schema"] == "https://opencode.ai/config.json"
        assert opencode["mcp"]["reflowfy-docs"] == {
            "type": "local",
            "command": ["reflowfy", "mcp"],
            "enabled": True,
        }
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

    def test_a_uv_project_runs_the_server_through_uv(self, tmp_path: Path) -> None:
        (tmp_path / "pyproject.toml").write_text("[project]\nname = 'x'\n")
        agent.install(tmp_path, "claude")
        entry = json.loads((tmp_path / ".mcp.json").read_text())["mcpServers"]["reflowfy-docs"]
        assert entry["command"] == "uv" and entry["args"] == ["run", "--quiet", "reflowfy", "mcp"]

    def test_remote_points_both_tools_at_the_docs_server(self, tmp_path: Path) -> None:
        agent.install(tmp_path, "both", docs="remote", docs_url="https://docs.example.com/")
        claude = json.loads((tmp_path / ".mcp.json").read_text())["mcpServers"]["reflowfy-docs"]
        assert claude == {"type": "http", "url": "https://docs.example.com/mcp"}
        opencode = json.loads((tmp_path / "opencode.json").read_text())["mcp"]["reflowfy-docs"]
        assert opencode == {
            "type": "remote",
            "url": "https://docs.example.com/mcp",
            "enabled": True,
        }

    def test_remote_without_an_address_is_refused(self, tmp_path: Path) -> None:
        with pytest.raises(ValueError, match="REFLOWFY_DOCS_URL"):
            agent.install(tmp_path, "both", docs="remote")
        with pytest.raises(ValueError, match="remote, local, none"):
            agent.install(tmp_path, "both", docs="carrier-pigeon")

    def test_none_writes_no_mcp_config(self, tmp_path: Path) -> None:
        agent.install(tmp_path, "both", docs="none")
        assert not (tmp_path / ".mcp.json").exists() and not (tmp_path / "opencode.json").exists()

    def test_the_entry_joins_an_existing_config_and_is_kept_unless_forced(
        self, tmp_path: Path
    ) -> None:
        (tmp_path / ".mcp.json").write_text(
            json.dumps({"mcpServers": {"other": {"command": "x"}}, "extra": 1})
        )
        result = agent.install(tmp_path, "claude")
        config = json.loads((tmp_path / ".mcp.json").read_text())
        assert config["extra"] == 1 and set(config["mcpServers"]) == {"other", "reflowfy-docs"}
        assert ".mcp.json" in result.updated

        mine = {"type": "http", "url": "https://mine/mcp"}
        config["mcpServers"]["reflowfy-docs"] = mine
        (tmp_path / ".mcp.json").write_text(json.dumps(config))
        kept = agent.install(tmp_path, "claude")
        assert ".mcp.json (reflowfy-docs)" in kept.kept
        assert (
            json.loads((tmp_path / ".mcp.json").read_text())["mcpServers"]["reflowfy-docs"] == mine
        )
        agent.install(tmp_path, "claude", force=True)
        entry = json.loads((tmp_path / ".mcp.json").read_text())["mcpServers"]["reflowfy-docs"]
        assert entry["command"] == "reflowfy"

    @pytest.mark.parametrize(
        "content,why",
        [("{not json", "Expecting"), ("[1]", "not a JSON object"), ('{"mcp": 3}', "'mcp' is not")],
    )
    def test_a_config_that_is_not_json_is_left_alone(
        self, tmp_path: Path, content: str, why: str
    ) -> None:
        (tmp_path / "opencode.json").write_text(content)
        result = agent.install(tmp_path, "opencode")
        assert (tmp_path / "opencode.json").read_text() == content
        assert len(result.unreadable) == 1 and why in result.unreadable[0]

    def test_claude_writes_the_same_as_both(self, tmp_path: Path) -> None:
        agent.install(tmp_path, "claude")
        assert (tmp_path / ".claude/skills/reflowfy/SKILL.md").is_file()
        assert (tmp_path / "CLAUDE.md").is_file() and (tmp_path / ".mcp.json").is_file()
        assert not (tmp_path / "opencode.json").exists()

    def test_opencode_writes_its_own_folder_and_no_claude_files(self, tmp_path: Path) -> None:
        agent.install(tmp_path, "opencode")
        assert (tmp_path / ".opencode/skills/reflowfy/SKILL.md").is_file()
        assert (tmp_path / "AGENTS.md").is_file() and (tmp_path / "opencode.json").is_file()
        assert not (tmp_path / "CLAUDE.md").exists()
        assert not (tmp_path / ".claude").exists() and not (tmp_path / ".mcp.json").exists()

    def test_an_unknown_agent_is_refused(self, tmp_path: Path) -> None:
        with pytest.raises(ValueError, match="claude, opencode, both"):
            agent.install(tmp_path, "emacs")

    def test_the_skill_is_refreshed_but_the_project_files_are_kept(self, tmp_path: Path) -> None:
        agent.install(tmp_path, "both")
        (tmp_path / "AGENTS.md").write_text("mine\n")
        (tmp_path / "CLAUDE.md").write_text("mine too\n")
        skill = tmp_path / ".claude/skills/reflowfy/SKILL.md"
        skill.write_text("old")

        result = agent.install(tmp_path, "both")

        assert skill.read_text() == agent.topic_text(agent.OVERVIEW)
        assert result.updated == [".claude/skills/reflowfy/SKILL.md"]
        assert result.kept == [
            "AGENTS.md",
            "CLAUDE.md",
            ".mcp.json (reflowfy-docs)",
            "opencode.json (reflowfy-docs)",
        ]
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
        agent.install(tmp_path, "both")
        agent.install(tmp_path, "both")
        again = agent.install(tmp_path, "both", force=True)
        assert again.created == [] and again.updated == [] and again.removed == []

    def test_force_overwrites_the_project_files(self, tmp_path: Path) -> None:
        (tmp_path / "AGENTS.md").write_text("mine\n")
        result = agent.install(tmp_path, "opencode", force=True)
        assert "AGENTS.md" in result.updated
        assert (tmp_path / "AGENTS.md").read_text().startswith("# Reflowfy project")


class TestCommands:
    def test_docs_lists_the_pages_by_section(self) -> None:
        out = runner.invoke(app, ["docs"]).output
        assert out.startswith(f"Reflowfy docs {reflowfy.__version__} from the reflowfy package")
        for topic in TOPICS:
            assert topic in out
        assert "Running Pipelines\n  operations/executions" in out
        assert "Also accepted: pipeline, sources" in out

    def test_docs_prints_a_page_verbatim(self) -> None:
        result = runner.invoke(app, ["docs", "destinations/kafka"])
        assert result.exit_code == 0
        assert "[field]" not in result.output  # no rich markup eating brackets
        assert result.output == agent.topic_text("destinations/kafka") + "\n"
        assert "{data.customer_id}" in result.output

    def test_docs_url_prints_the_live_address(self) -> None:
        result = runner.invoke(app, ["docs", "chaining", "--url"])
        assert result.exit_code == 0
        assert result.output == "https://reflowfy.dev/operations/chaining\n"

    def test_docs_overview_prints_the_skill(self) -> None:
        assert "name: reflowfy" in runner.invoke(app, ["docs", "overview"]).output

    def test_docs_unknown_topic_exits_2(self) -> None:
        result = runner.invoke(app, ["docs", "nope"])
        assert result.exit_code == 2
        assert "unknown topic 'nope'" in result.output
        assert runner.invoke(app, ["docs", "nope", "--url"]).exit_code == 2

    def test_docs_ambiguous_name_exits_2_and_lists_the_pages(self) -> None:
        result = runner.invoke(app, ["docs", "api"])
        assert result.exit_code == 2
        assert "topic 'api' is ambiguous: sources/api, destinations/api" in result.output

    def test_docs_search_prints_the_best_sections(self) -> None:
        result = runner.invoke(app, ["docs", "--search", "kafka message headers", "--limit", "2"])
        assert result.exit_code == 0, result.output
        first = result.output.splitlines()[0]
        assert first == "destinations/kafka › Message headers: `headers`"
        assert "https://reflowfy.dev/destinations/kafka#message-headers-headers" in result.output

    def test_docs_search_with_no_match_exits_1(self) -> None:
        result = runner.invoke(app, ["docs", "-s", "zzzqqq"])
        assert result.exit_code == 1 and "nothing matches 'zzzqqq'" in result.output

    @pytest.mark.parametrize(
        "args",
        [
            ["docs", "--from", "https://d.example"],
            ["docs", "--reset"],
            ["docs", "retries", "-s", "x"],
        ],
    )
    def test_docs_refuses_options_that_do_not_go_together(self, args: List[str]) -> None:
        result = runner.invoke(app, args)
        assert result.exit_code == 2, result.output

    def test_docs_reads_a_broken_reflowfy_docs_as_an_error(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv(library.ENV_BUNDLE, str(tmp_path / "nope"))
        result = runner.invoke(app, ["docs"])
        assert result.exit_code == 1 and "no such bundle folder or file" in result.output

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
        (tmp_path / ".claude/skills/reflowfy/references").mkdir()
        (tmp_path / ".claude/skills/reflowfy/references/testing.md").write_text("old")
        out = runner.invoke(app, ["skill", "install", str(tmp_path)]).output
        assert "Removed .claude/skills/reflowfy/references/testing.md (no longer shipped)" in out

    def test_installing_logs_counts_under_names_logging_allows(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        # 'created' is a LogRecord attribute: using it as an extra key raises KeyError.
        with caplog.at_level("INFO"):
            agent.install(tmp_path, "both")
        record = next(r for r in caplog.records if r.getMessage() == "agent_context_installed")
        assert getattr(record, "files_created") == 5
        assert getattr(record, "files_removed") == 0
        assert getattr(record, "docs_mode") == "local"
        assert getattr(record, "docs_commit") == agent.docs_commit()

    def test_the_install_log_names_no_commit_it_cannot_know(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        # Remote: the server's commit is not known here. A broken REFLOWFY_DOCS must not fail
        # an install whose files are already written.
        monkeypatch.setenv(library.ENV_BUNDLE, str(tmp_path / "nope"))
        (tmp_path / "local").mkdir()
        with caplog.at_level("INFO"):
            agent.install(tmp_path / "local", "claude")
            agent.install(tmp_path, "claude", docs="remote", docs_url="https://d.example")
        commits = [
            getattr(r, "docs_commit")
            for r in caplog.records
            if r.getMessage() == "agent_context_installed"
        ]
        assert commits == [None, None]
        assert (tmp_path / "local" / ".claude/skills/reflowfy/SKILL.md").is_file()

    def test_skill_install_rejects_a_bad_agent_and_a_missing_folder(self, tmp_path: Path) -> None:
        bad = runner.invoke(app, ["skill", "install", str(tmp_path), "--agent", "emacs"])
        assert bad.exit_code == 2 and "--agent must be one of" in bad.output
        missing = runner.invoke(app, ["skill", "install", str(tmp_path / "nope")])
        assert missing.exit_code == 2 and "is not a directory" in missing.output

    def test_skill_install_docs_options(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        remote = runner.invoke(
            app, ["skill", "install", str(tmp_path), "--docs-url", "https://docs.example.com"]
        )
        assert remote.exit_code == 0, remote.output
        assert "Docs: https://docs.example.com/mcp" in remote.output
        url = json.loads((tmp_path / ".mcp.json").read_text())["mcpServers"]["reflowfy-docs"]["url"]
        assert url == "https://docs.example.com/mcp"

        monkeypatch.setenv(library.ENV_URL, "https://env.example.com/mcp")
        env = runner.invoke(app, ["skill", "install", str(tmp_path / "e"), "--agent", "claude"])
        assert env.exit_code == 2  # not a directory: checked after the options
        (tmp_path / "e").mkdir()
        env = runner.invoke(app, ["skill", "install", str(tmp_path / "e"), "--agent", "claude"])
        assert "Docs: https://env.example.com/mcp" in env.output

        local = runner.invoke(
            app, ["skill", "install", str(tmp_path / "e"), "--docs", "local", "--force"]
        )
        assert "Docs: reflowfy mcp (offline)" in local.output

    def test_skill_install_reports_a_config_it_could_not_read(self, tmp_path: Path) -> None:
        (tmp_path / ".mcp.json").write_text("{oops")
        out = runner.invoke(app, ["skill", "install", str(tmp_path), "--agent", "claude"]).output
        assert "not valid JSON, left alone" in out

    @pytest.mark.parametrize(
        "args,message",
        [
            (["--docs", "remote"], "--docs remote needs the docs server's address"),
            (["--docs", "fax"], "--docs must be one of: remote, local, none"),
        ],
    )
    def test_skill_install_refuses_bad_docs_options(
        self, tmp_path: Path, args: List[str], message: str
    ) -> None:
        result = runner.invoke(app, ["skill", "install", str(tmp_path), *args])
        assert result.exit_code == 2 and message in result.output

    def test_init_writes_the_agent_context_by_default(self, tmp_path: Path) -> None:
        result = runner.invoke(app, ["init", str(tmp_path), "--name", "demo", "--no-lock"])
        assert result.exit_code == 0, result.output
        assert (tmp_path / ".claude/skills/reflowfy/SKILL.md").is_file()
        assert (tmp_path / "AGENTS.md").is_file()
        entry = json.loads((tmp_path / ".mcp.json").read_text())["mcpServers"]["reflowfy-docs"]
        assert entry["command"] == "uv"  # init made a uv project

    def test_init_docs_remote(self, tmp_path: Path) -> None:
        result = runner.invoke(
            app,
            [
                "init",
                str(tmp_path),
                "--name",
                "demo",
                "--no-lock",
                "--docs-url",
                "https://d.example",
            ],
        )
        assert result.exit_code == 0, result.output
        entry = json.loads((tmp_path / "opencode.json").read_text())["mcp"]["reflowfy-docs"]
        assert entry["url"] == "https://d.example/mcp"
        bad = runner.invoke(app, ["init", str(tmp_path / "b"), "--no-lock", "--docs", "remote"])
        assert bad.exit_code == 2 and not (tmp_path / "b").exists()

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
