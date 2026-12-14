"""The agent context in a real project: ``init``, ``docs``, ``mcp`` and ``skill install`` as
subprocesses."""

import json


def test_init_writes_the_context_for_both_tools(project):
    p = project.path
    assert (p / "AGENTS.md").is_file()
    assert (p / "CLAUDE.md").read_text() == "@AGENTS.md\n"
    skill = p / ".claude/skills/reflowfy"
    assert (skill / "SKILL.md").read_text().startswith("---\nname: reflowfy\n")
    assert [f.name for f in skill.iterdir()] == ["SKILL.md"]  # the pages come over MCP
    assert not (p / ".opencode").exists()
    server = json.loads((p / ".mcp.json").read_text())["mcpServers"]["reflowfy-docs"]
    assert server == {
        "type": "stdio",
        "command": "uv",
        "args": ["run", "--quiet", "reflowfy", "mcp"],
    }
    assert json.loads((p / "opencode.json").read_text())["mcp"]["reflowfy-docs"]["type"] == "local"


def test_docs_lists_and_prints_without_a_network(project):
    listing = project.cli("docs")
    assert listing.code == 0, str(listing)
    assert "core-concepts/transformations" in listing.out

    page = project.cli("docs", "chaining")
    assert page.code == 0, str(page)
    assert "start_pipeline" in page.out and "pipeline_destination" in page.out
    assert page.out.startswith("# ")

    url = project.cli("docs", "operations/chaining", "--url")
    assert url.code == 0 and url.out.strip() == "https://reflowfy.dev/operations/chaining"

    unknown = project.cli("docs", "nope")
    assert unknown.code == 2
    assert "unknown topic 'nope'" in unknown.text

    found = project.cli("docs", "--search", "retry a failed job", "--limit", "1")
    assert found.code == 0, str(found)
    assert found.out.startswith("operations/retries")


def test_mcp_answers_an_agent_over_stdio(project):
    messages = [
        {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {"protocolVersion": "2025-06-18"},
        },
        {"jsonrpc": "2.0", "method": "notifications/initialized"},
        {"jsonrpc": "2.0", "id": 2, "method": "tools/list"},
        {
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {"name": "search_docs", "arguments": {"query": "kafka headers", "limit": 1}},
        },
    ]
    result = project.cli("mcp", input="".join(json.dumps(m) + "\n" for m in messages))

    assert result.code == 0, str(result)
    answers = [json.loads(line) for line in result.out.splitlines()]  # stdout is only protocol
    assert [a["id"] for a in answers] == [1, 2, 3]
    assert answers[0]["result"]["serverInfo"]["name"] == "reflowfy-docs"
    assert len(answers[1]["result"]["tools"]) == 3
    assert answers[2]["result"]["structuredContent"]["result"][0]["id"] == "destinations/kafka"
    assert "reflowfy mcp:" in result.err


def test_skill_install_for_opencode_adds_its_folder_and_keeps_the_instructions(project):
    (project.path / "AGENTS.md").write_text("my rules\n")

    result = project.cli("skill", "install", "--agent", "opencode")

    assert result.code == 0, str(result)
    assert (project.path / ".opencode/skills/reflowfy/SKILL.md").is_file()
    assert (project.path / "AGENTS.md").read_text() == "my rules\n"
    assert "AGENTS.md already exists, kept" in result.text
