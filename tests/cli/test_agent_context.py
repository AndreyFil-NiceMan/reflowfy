"""The agent context in a real project: ``init`` and ``skill install`` as subprocesses. The docs
come from the reflowfy-docs server over MCP; nothing serves them from the package."""

import json

URL = "https://docs.example.com"


def test_init_writes_the_context_but_no_server_it_does_not_know(project):
    p = project.path
    assert (p / "AGENTS.md").is_file()
    assert (p / "CLAUDE.md").read_text() == "@AGENTS.md\n"
    skill = p / ".claude/skills/reflowfy"
    assert (skill / "SKILL.md").read_text().startswith("---\nname: reflowfy\n")
    assert [f.name for f in skill.iterdir()] == ["SKILL.md"]  # the pages come over MCP
    assert not (p / ".opencode").exists()
    # `init` ran with no --docs-url and no REFLOWFY_DOCS_URL: no MCP entry to a guessed address.
    assert not (p / ".mcp.json").exists() and not (p / "opencode.json").exists()


def test_skill_install_points_both_tools_at_the_docs_server(project):
    result = project.cli("skill", "install", "--docs-url", URL)

    assert result.code == 0, str(result)
    assert f"Docs: {URL}/mcp" in result.text
    claude = json.loads((project.path / ".mcp.json").read_text())["mcpServers"]["reflowfy-docs"]
    assert claude == {"type": "http", "url": f"{URL}/mcp"}
    opencode = json.loads((project.path / "opencode.json").read_text())["mcp"]["reflowfy-docs"]
    assert opencode == {"type": "remote", "url": f"{URL}/mcp", "enabled": True}


def test_the_local_docs_commands_are_gone(project):
    for command in ("docs", "mcp"):
        assert project.cli(command).code == 2


def test_skill_install_for_opencode_adds_its_folder_and_keeps_the_instructions(project):
    (project.path / "AGENTS.md").write_text("my rules\n")

    result = project.cli("skill", "install", "--agent", "opencode", "--docs-url", URL)

    assert result.code == 0, str(result)
    assert (project.path / ".opencode/skills/reflowfy/SKILL.md").is_file()
    assert (project.path / "AGENTS.md").read_text() == "my rules\n"
    assert "AGENTS.md already exists, kept" in result.text
