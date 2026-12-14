"""The agent context in a real project: ``init``, ``docs`` and ``skill install`` as subprocesses."""


def test_init_writes_the_context_for_both_tools(project):
    p = project.path
    assert (p / "AGENTS.md").is_file()
    assert (p / "CLAUDE.md").read_text() == "@AGENTS.md\n"
    skill = p / ".claude/skills/reflowfy"
    assert (skill / "SKILL.md").read_text().startswith("---\nname: reflowfy\n")
    assert (skill / "docs/operations/retries.md").read_text().startswith("# ")
    assert not (skill / "references").exists()
    assert not (p / ".opencode").exists()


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


def test_skill_install_for_opencode_adds_its_folder_and_keeps_the_instructions(project):
    (project.path / "AGENTS.md").write_text("my rules\n")

    result = project.cli("skill", "install", "--agent", "opencode")

    assert result.code == 0, str(result)
    assert (project.path / ".opencode/skills/reflowfy/SKILL.md").is_file()
    assert (project.path / "AGENTS.md").read_text() == "my rules\n"
    assert "AGENTS.md already exists, kept" in result.text
