"""``scripts/sync_agent_docs.py``: the docs site's pages, bundled into the agent skill."""

import importlib.util
import json
import subprocess
import sys
from pathlib import Path
from types import ModuleType

import pytest

SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "sync_agent_docs.py"


def _load() -> ModuleType:
    spec = importlib.util.spec_from_file_location("sync_agent_docs", SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules["sync_agent_docs"] = module
    spec.loader.exec_module(module)
    return module


sync = _load()

SIDEBARS = """
const mainSidebar = [
  'intro',
  'roadmap',
  {
    type: 'category',
    label: 'Core Concepts',
    items: [
      {
        type: 'category',
        label: 'Pipelines',
        items: [
          'core-concepts/pipelines/basics',
        ],
      },
      {
        type: 'category',
        label: 'Transformations',
        link: {type: 'doc', id: 'core-concepts/transformations'},
        items: ['core-concepts/skipping'],
      },
    ],
  },
  {
    type: 'category',
    label: 'Testing',
    items: ['testing/testing'],
  },
  'recipes',
];
"""

PAGES = {
    "intro": "---\nsidebar_position: 1\n---\n\n# Introduction\n\nSee [roadmap](roadmap.md) "
    "and [skips](core-concepts/skipping.md#skipjob).\n",
    "roadmap": "---\nid: roadmap\ntitle: Roadmap\n---\n\n# Roadmap\n",
    "core-concepts/pipelines/basics": "---\ntitle: Pipeline Basics\n---\n\nNo heading here, "
    "see [steps](../transformations.md).\n",
    "core-concepts/transformations": "# Transformations\n\nBody.\n",
    "core-concepts/skipping": "# Skipping\n\nBack to [the roadmap](../roadmap.md#next) "
    "or [online](https://example.com/x.md).\n",
    "testing/testing": "# Testing\n",
    "recipes": "# Recipes\n",
}


def _docs_repo(tmp_path: Path) -> Path:
    repo = tmp_path / "reflowfy-docs"
    (repo / "docs/superpowers").mkdir(parents=True)
    (repo / "docs/superpowers/plan.md").write_text("# not published")
    (repo / "sidebars.ts").write_text(SIDEBARS)
    for doc_id, text in PAGES.items():
        path = repo / "docs" / f"{doc_id}.md"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)
    return repo


class TestSidebarOrder:
    def test_ids_come_in_order_with_their_top_level_section(self) -> None:
        assert sync.sidebar_order(SIDEBARS) == [
            ("intro", ""),
            ("roadmap", ""),
            ("core-concepts/pipelines/basics", "Core Concepts"),
            ("core-concepts/transformations", "Core Concepts"),
            ("core-concepts/skipping", "Core Concepts"),
            ("testing/testing", "Testing"),
            ("recipes", ""),
        ]


class TestConvert:
    def test_front_matter_goes_and_the_url_is_named(self, tmp_path: Path) -> None:
        pages = {p.id: p for p in sync.collect(_docs_repo(tmp_path))}
        intro = pages["intro"].text
        assert intro.startswith("# Introduction\n\n> Online: https://reflowfy.dev/intro\n\n")
        assert "sidebar_position" not in intro

    def test_a_link_to_a_page_not_bundled_becomes_its_url(self, tmp_path: Path) -> None:
        pages = {p.id: p for p in sync.collect(_docs_repo(tmp_path))}
        assert "roadmap" not in pages
        assert "[roadmap](https://reflowfy.dev/roadmap)" in pages["intro"].text
        assert "[skips](core-concepts/skipping.md#skipjob)" in pages["intro"].text
        skipping = pages["core-concepts/skipping"].text
        assert "[the roadmap](https://reflowfy.dev/roadmap#next)" in skipping
        assert "[online](https://example.com/x.md)" in skipping

    def test_the_title_comes_from_front_matter_when_the_page_has_no_heading(
        self, tmp_path: Path
    ) -> None:
        pages = {p.id: p for p in sync.collect(_docs_repo(tmp_path))}
        basics = pages["core-concepts/pipelines/basics"]
        assert basics.title == "Pipeline Basics"
        assert basics.text.startswith("# Pipeline Basics\n\n> Online: ")
        assert "[steps](../transformations.md)" in basics.text

    def test_a_slug_sets_the_url(self) -> None:
        title, text = sync.convert("intro", "---\nslug: /\n---\n\n# Hi\n", set())
        assert title == "Hi" and "> Online: https://reflowfy.dev/\n" in text


class TestCollect:
    def test_a_sidebar_entry_with_no_page_is_an_error(self, tmp_path: Path) -> None:
        repo = _docs_repo(tmp_path)
        (repo / "docs/recipes.md").unlink()
        with pytest.raises(SystemExit, match="do not exist: recipes"):
            sync.collect(repo)

    def test_a_page_missing_from_the_sidebar_is_an_error(self, tmp_path: Path) -> None:
        repo = _docs_repo(tmp_path)
        (repo / "docs/orphan.md").write_text("# Orphan\n")
        with pytest.raises(SystemExit, match="not in sidebars.ts.*orphan"):
            sync.collect(repo)


class TestMain:
    def test_sync_writes_pages_and_manifest_then_check_passes(self, tmp_path: Path) -> None:
        repo = _docs_repo(tmp_path)
        target = tmp_path / "bundle"
        (target / "old").mkdir(parents=True)
        (target / "old/stale.md").write_text("gone")

        assert sync.main(["--docs-repo", str(repo), "--target", str(target)]) == 0

        assert not (target / "old").exists()
        manifest = json.loads((target / "manifest.json").read_text())
        assert manifest["commit"] == "unknown"  # not a git checkout
        assert [p["id"] for p in manifest["pages"]] == [
            "intro",
            "core-concepts/pipelines/basics",
            "core-concepts/transformations",
            "core-concepts/skipping",
            "testing/testing",
            "recipes",
        ]
        first = manifest["pages"][0]
        assert first["sha256"] == sync.sha256((target / "intro.md").read_text())
        assert sync.main(["--docs-repo", str(repo), "--target", str(target), "--check"]) == 0

        (repo / "docs/recipes.md").write_text("# Recipes\n\nNew.\n")
        assert sync.main(["--docs-repo", str(repo), "--target", str(target), "--check"]) == 1

    def test_the_commit_is_read_from_git(self, tmp_path: Path) -> None:
        repo = _docs_repo(tmp_path)
        git = ["git", "-C", str(repo), "-c", "user.name=t", "-c", "user.email=t@t"]
        subprocess.run([*git, "init", "-q"], check=True)
        subprocess.run([*git, "add", "."], check=True)
        subprocess.run([*git, "commit", "-qm", "docs"], check=True)
        head = subprocess.run(
            [*git, "rev-parse", "HEAD"], check=True, capture_output=True, text=True
        ).stdout.strip()
        target = tmp_path / "bundle"
        sync.main(["--docs-repo", str(repo), "--target", str(target)])
        assert json.loads((target / "manifest.json").read_text())["commit"] == head
