#!/usr/bin/env python3
"""Put the docs site's bundle into the package: the offline copy of the documentation.

``reflowfy docs`` and ``reflowfy mcp`` read the docs from ``REFLOWFY_DOCS``, else from the
cache ``reflowfy docs update`` fills from a docs server, else from the copy inside the package
(``reflowfy/agent/content/docs``: ``manifest.json``, ``search.json``, ``pages/<id>.md``). This
script refreshes that copy. Run it before a release:

    python3 scripts/sync_agent_docs.py --docs-repo ../reflowfy-docs
    python3 scripts/sync_agent_docs.py --bundle path/to/bundle.tar.gz
    python3 scripts/sync_agent_docs.py --docs-repo ../reflowfy-docs --check   # exit 1 if stale

``--docs-repo`` runs the docs repository's own builder (``agent/reflowfy_docs/bundle.py``,
standard library only), so pages are converted in one place; ``--bundle`` takes one a docs
server published (``/agent/<version>/bundle.tar.gz``). Never edit the copy by hand: a unit
test compares every page with its hash in the manifest.
"""

import argparse
import io
import json
import re
import subprocess
import sys
import tarfile
import tempfile
from pathlib import Path
from typing import Dict, List, Optional

REPO = Path(__file__).resolve().parent.parent
TARGET = REPO / "reflowfy" / "agent" / "content" / "docs"
MANIFEST = "manifest.json"
#: Where the pages' "Online:" lines point.
SITE = "https://reflowfy.dev"


def reflowfy_version() -> str:
    text = (REPO / "reflowfy" / "__init__.py").read_text(encoding="utf-8")
    match = re.search(r'^__version__ = "([^"]+)"', text, re.M)
    return match.group(1) if match else "latest"


def build_from_repo(docs_repo: Path, site: str, version: str) -> bytes:
    """The docs repository's bundle, built by its own builder."""
    builder = docs_repo / "agent"
    if not (builder / "reflowfy_docs" / "bundle.py").is_file():
        raise SystemExit(f"{docs_repo} has no agent/reflowfy_docs/bundle.py: is it reflowfy-docs?")
    with tempfile.TemporaryDirectory() as out:
        command = [sys.executable, "-m", "reflowfy_docs.bundle"]
        command += ["--docs-root", str(docs_repo.resolve()), "--out", out]
        command += ["--site", site, "--version", version]
        subprocess.run(command, cwd=builder, check=True, stdout=subprocess.DEVNULL)
        return (Path(out) / "agent" / version / "bundle.tar.gz").read_bytes()


def unpack(data: bytes) -> Dict[str, bytes]:
    """The bundle's files, keyed by path: ``manifest.json``, ``search.json``, ``pages/…``."""
    files: Dict[str, bytes] = {}
    with tarfile.open(fileobj=io.BytesIO(data), mode="r:gz") as tar:
        for member in tar.getmembers():
            name = member.name
            if not member.isfile() or name.startswith("/") or ".." in name.split("/"):
                continue
            extracted = tar.extractfile(member)
            if extracted is not None:
                files[name.removeprefix("./")] = extracted.read()
    if MANIFEST not in files:
        raise SystemExit("the bundle has no manifest.json")
    pages = json.loads(files[MANIFEST])["pages"]
    missing = [p["id"] for p in pages if f"pages/{p['id']}.md" not in files]
    if missing:
        raise SystemExit(f"the bundle lacks pages its manifest names: {missing}")
    return files


def _current(target: Path) -> Dict[str, bytes]:
    if not target.is_dir():
        return {}
    return {
        p.relative_to(target).as_posix(): p.read_bytes() for p in target.rglob("*") if p.is_file()
    }


def write(target: Path, files: Dict[str, bytes]) -> None:
    for relative in set(_current(target)) - set(files):
        (target / relative).unlink()
    for relative, data in files.items():
        path = target / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
    for folder in sorted(target.rglob("*"), reverse=True):
        if folder.is_dir() and not any(folder.iterdir()):
            folder.rmdir()


def _without_commit(files: Dict[str, bytes]) -> Dict[str, object]:
    """The bundle's files with the manifest parsed and its docs commit left out."""
    out: Dict[str, object] = {k: v for k, v in files.items() if k != MANIFEST}
    if MANIFEST in files:
        try:
            manifest = json.loads(files[MANIFEST])
        except ValueError:
            manifest = files[MANIFEST]
        if isinstance(manifest, dict):
            manifest.pop("commit", None)
        out[MANIFEST] = manifest
    return out


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--docs-repo", type=Path, help="a reflowfy-docs checkout")
    source.add_argument("--bundle", type=Path, help="a bundle.tar.gz a docs server published")
    parser.add_argument("--site", default=SITE, help="the address the pages' Online lines name")
    parser.add_argument("--target", type=Path, default=TARGET, help=argparse.SUPPRESS)
    parser.add_argument("--check", action="store_true", help="exit 1 if the copy is stale")
    args = parser.parse_args(argv)

    if args.docs_repo is not None:
        data = build_from_repo(args.docs_repo, args.site.rstrip("/"), reflowfy_version())
    else:
        data = args.bundle.read_bytes()
    files = unpack(data)
    if args.check:
        # The commit may differ while the pages are the same: compare all but it.
        same = _without_commit(files) == _without_commit(_current(args.target))
        print("agent docs are up to date" if same else "agent docs are stale: run the sync")
        return 0 if same else 1
    write(args.target, files)
    pages = len(json.loads(files[MANIFEST])["pages"])
    print(f"bundled {pages} pages into {args.target}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
