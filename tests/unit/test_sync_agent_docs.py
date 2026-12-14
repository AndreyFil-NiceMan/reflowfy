"""``scripts/sync_agent_docs.py``: the docs site's bundle, unpacked into the package."""

import gzip
import importlib.util
import io
import json
import sys
import tarfile
from pathlib import Path
from types import ModuleType
from typing import Dict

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


def bundle(pages: Dict[str, str], extra: Dict[str, bytes] | None = None) -> bytes:
    files: Dict[str, bytes] = {
        "manifest.json": json.dumps(
            {"commit": "abc", "pages": [{"id": i} for i in pages]}
        ).encode(),
        "search.json": b"[]",
        **{f"pages/{i}.md": text.encode() for i, text in pages.items()},
        **(extra or {}),
    }
    raw = io.BytesIO()
    with tarfile.open(fileobj=raw, mode="w") as tar:
        for name, data in files.items():
            info = tarfile.TarInfo(name)
            info.size = len(data)
            tar.addfile(info, io.BytesIO(data))
    return gzip.compress(raw.getvalue())


#: A stand-in for reflowfy-docs' builder: writes the bundle it is asked for.
FAKE_BUILDER = """
import argparse, pathlib, shutil, sys
p = argparse.ArgumentParser()
for a in ("--docs-root", "--out", "--site", "--version"):
    p.add_argument(a)
args = p.parse_args()
out = pathlib.Path(args.out) / "agent" / args.version
out.mkdir(parents=True)
shutil.copy(pathlib.Path(args.docs_root) / "bundle.tar.gz", out / "bundle.tar.gz")
(pathlib.Path(args.docs_root) / "asked.txt").write_text(args.site + " " + args.version)
"""


@pytest.fixture
def docs_repo(tmp_path: Path) -> Path:
    repo = tmp_path / "reflowfy-docs"
    (repo / "agent" / "reflowfy_docs").mkdir(parents=True)
    (repo / "agent" / "reflowfy_docs" / "__init__.py").write_text("")
    (repo / "agent" / "reflowfy_docs" / "bundle.py").write_text(FAKE_BUILDER)
    (repo / "bundle.tar.gz").write_bytes(bundle({"intro": "# Intro\n"}))
    return repo


class TestMain:
    def test_sync_from_the_docs_repo_then_check_passes(
        self, docs_repo: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        target = tmp_path / "content" / "docs"
        (target / "pages" / "gone").mkdir(parents=True)
        (target / "pages" / "gone" / "old.md").write_text("a page the site dropped")

        assert sync.main(["--docs-repo", str(docs_repo), "--target", str(target)]) == 0

        assert (target / "pages" / "intro.md").read_text() == "# Intro\n"
        assert (target / "search.json").read_text() == "[]"
        assert not (target / "pages" / "gone").exists()
        version = sync.reflowfy_version()
        assert (docs_repo / "asked.txt").read_text() == f"https://reflowfy.dev {version}"
        assert "bundled 1 pages" in capsys.readouterr().out
        assert sync.main(["--docs-repo", str(docs_repo), "--target", str(target), "--check"]) == 0

    def test_check_fails_when_a_page_changed(self, tmp_path: Path) -> None:
        target = tmp_path / "docs"
        first, second = tmp_path / "a.tar.gz", tmp_path / "b.tar.gz"
        first.write_bytes(bundle({"intro": "# Intro\n"}))
        second.write_bytes(bundle({"intro": "# Intro, edited\n"}))
        sync.main(["--bundle", str(first), "--target", str(target)])
        assert sync.main(["--bundle", str(second), "--target", str(target), "--check"]) == 1

    def test_only_the_commit_changing_is_not_stale(self, tmp_path: Path) -> None:
        target = tmp_path / "docs"
        packed = tmp_path / "a.tar.gz"
        packed.write_bytes(bundle({"intro": "# Intro\n"}))
        sync.main(["--bundle", str(packed), "--target", str(target)])
        manifest = json.loads((target / "manifest.json").read_text())
        (target / "manifest.json").write_text(json.dumps({**manifest, "commit": "other"}))
        assert sync.main(["--bundle", str(packed), "--target", str(target), "--check"]) == 0
        manifest["pages"][0]["title"] = "Renamed"
        (target / "manifest.json").write_text(json.dumps(manifest))
        assert sync.main(["--bundle", str(packed), "--target", str(target), "--check"]) == 1
        (target / "manifest.json").write_text("not json")
        assert sync.main(["--bundle", str(packed), "--target", str(target), "--check"]) == 1

    def test_a_bundle_missing_a_page_or_its_manifest_is_refused(self, tmp_path: Path) -> None:
        broken = tmp_path / "b.tar.gz"
        broken.write_bytes(bundle({}, extra={"manifest.json": b'{"pages": [{"id": "x"}]}'}))
        with pytest.raises(SystemExit, match=r"lacks pages its manifest names: \['x'\]"):
            sync.main(["--bundle", str(broken), "--target", str(tmp_path / "t")])

    def test_entries_outside_the_bundle_are_skipped(self) -> None:
        files = sync.unpack(bundle({"intro": "x"}, extra={"../evil": b"x", "/abs": b"y"}))
        assert set(files) == {"manifest.json", "search.json", "pages/intro.md"}
        dotted = sync.unpack(bundle({}, extra={"./manifest.json": b'{"pages": []}'}))
        assert dotted["manifest.json"] == b'{"pages": []}'

    def test_a_folder_that_is_not_the_docs_repo_is_refused(self, tmp_path: Path) -> None:
        with pytest.raises(SystemExit, match="is it reflowfy-docs"):
            sync.main(["--docs-repo", str(tmp_path), "--target", str(tmp_path / "t")])

    def test_the_packaged_copy_is_current_with_its_own_manifest(self) -> None:
        manifest = json.loads((sync.TARGET / "manifest.json").read_text())
        assert {f"pages/{p['id']}.md" for p in manifest["pages"]} <= {
            p.relative_to(sync.TARGET).as_posix() for p in sync.TARGET.rglob("*.md")
        }
