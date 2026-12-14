#!/usr/bin/env python3
"""Bundle the docs site (github.com/AndreyFil-NiceMan/reflowfy-docs) into the agent skill.

The skill that ``reflowfy skill install`` writes, and the text ``reflowfy docs`` prints, are
the docs site's own Markdown pages, shipped inside the wheel so an agent with no network
still has them. This script copies them from a checkout of the docs repository into
``reflowfy/agent/content/docs/`` and writes ``manifest.json`` beside them (the docs commit,
and each page's id, title, section, live URL and hash). Run it before a release:

    python3 scripts/sync_agent_docs.py --docs-repo ../reflowfy-docs
    python3 scripts/sync_agent_docs.py --docs-repo ../reflowfy-docs --check   # exit 1 if stale

Never edit the bundled pages by hand: change the docs repository and sync again (a unit test
compares every page with its hash in the manifest).

What changes on the way in:
- the Docusaurus front matter goes (its ``title`` becomes the H1 when the page has none);
- a line under the H1 names the page's live URL;
- a relative link to a page that is not bundled (``EXCLUDED``) becomes its live URL.
Relative links between bundled pages keep working: the folder layout is the site's.
"""

import argparse
import hashlib
import json
import posixpath
import re
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, List, Optional, Tuple

REPO = Path(__file__).resolve().parent.parent
TARGET = REPO / "reflowfy" / "agent" / "content" / "docs"
MANIFEST = "manifest.json"
SITE = "https://reflowfy.dev"
SOURCE = "github.com/AndreyFil-NiceMan/reflowfy-docs"

#: Pages of the site that are not for writing or running a pipeline.
EXCLUDED = {"roadmap"}

FRONT_MATTER = re.compile(r"\A---\n(.*?)\n---\n+", re.S)
#: A Markdown link whose target is a relative ``.md`` path, with an optional #anchor.
MD_LINK = re.compile(r"\]\((?!https?://|/|#)([^)\s#]+\.md)(#[^)\s]*)?\)")
SIDEBAR_ID = re.compile(r"'([a-z0-9][a-z0-9\-/]*)'")
CATEGORY = re.compile(r"label:\s*'([^']+)'")
LINK_ID = re.compile(r"id:\s*'([^']+)'")


@dataclass
class Page:
    id: str
    title: str
    section: str
    url: str
    text: str


def _front_matter(text: str) -> Tuple[Dict[str, str], str]:
    match = FRONT_MATTER.match(text)
    if not match:
        return {}, text
    fields: Dict[str, str] = {}
    for line in match.group(1).splitlines():
        if ":" in line:
            key, value = line.split(":", 1)
            fields[key.strip()] = value.strip().strip("'\"")
    return fields, text[match.end() :]


def page_url(doc_id: str, slug: Optional[str] = None) -> str:
    """The live URL of a doc: the site serves docs at its root, by path (or ``slug``)."""
    if slug:
        return SITE + (slug if slug.startswith("/") else "/" + slug)
    return f"{SITE}/{doc_id}"


def _rewrite_links(body: str, doc_id: str, bundled: set[str]) -> str:
    folder = posixpath.dirname(doc_id)

    def replace(match: "re.Match[str]") -> str:
        target = posixpath.normpath(posixpath.join(folder, match.group(1)))[: -len(".md")]
        anchor = match.group(2) or ""
        if target in bundled:
            return match.group(0)
        return f"]({page_url(target)}{anchor})"

    return MD_LINK.sub(replace, body)


def convert(doc_id: str, raw: str, bundled: set[str]) -> Tuple[str, str]:
    """A site page as the skill ships it: (title, Markdown)."""
    fields, body = _front_matter(raw)
    body = _rewrite_links(body, doc_id, bundled)
    heading = re.match(r"# (.+)\n", body)
    if heading:
        title = heading.group(1).strip()
        rest = body[heading.end() :]
    else:
        title = fields.get("title") or doc_id.rsplit("/", 1)[-1].replace("-", " ").capitalize()
        rest = body
    url = page_url(doc_id, fields.get("slug"))
    text = f"# {title}\n\n> Online: {url}\n\n{rest.lstrip()}"
    return title, text.rstrip() + "\n"


def sidebar_order(sidebars: str) -> List[Tuple[str, str]]:
    """(doc id, top-level section label) in the order ``sidebars.ts`` lists them.

    A top-level doc entry (``'intro'``) has the section ``""``; a category's ``link`` doc
    counts as its first page.
    """
    order: List[Tuple[str, str]] = []
    section = ""
    depth = 0  # how many [ are open: 1 inside mainSidebar, 2+ inside a category's items
    for line in sidebars.splitlines():
        label = CATEGORY.search(line)
        if label and depth == 1:
            section = label.group(1)
        linked = LINK_ID.search(line)
        if linked:
            order.append((linked.group(1), section))
        elif depth >= 1 and "label:" not in line and "type:" not in line:
            # items: ['a', 'b'] on one line: the ids sit one [ deeper than the line starts.
            inner = depth + line.split("'", 1)[0].count("[")
            for doc_id in SIDEBAR_ID.findall(line):
                order.append((doc_id, section if inner > 1 else ""))
        depth += line.count("[") - line.count("]")
    return order


def collect(docs_repo: Path) -> List[Page]:
    """Every bundled page of a docs checkout, in sidebar order."""
    docs = docs_repo / "docs"
    order = sidebar_order((docs_repo / "sidebars.ts").read_text(encoding="utf-8"))
    on_disk = {
        p.relative_to(docs).with_suffix("").as_posix()
        for p in docs.rglob("*.md")
        if "superpowers" not in p.parts
    }
    missing = [doc_id for doc_id, _ in order if doc_id not in on_disk]
    if missing:
        raise SystemExit(f"sidebars.ts names pages that do not exist: {', '.join(missing)}")
    unlisted = on_disk - {doc_id for doc_id, _ in order} - EXCLUDED
    if unlisted:
        raise SystemExit(f"pages not in sidebars.ts (add them or EXCLUDED): {sorted(unlisted)}")
    bundled = {doc_id for doc_id, _ in order} - EXCLUDED
    pages: List[Page] = []
    for doc_id, section in order:
        if doc_id in EXCLUDED:
            continue
        raw = (docs / f"{doc_id}.md").read_text(encoding="utf-8")
        title, text = convert(doc_id, raw, bundled)
        fields, _ = _front_matter(raw)
        pages.append(Page(doc_id, title, section, page_url(doc_id, fields.get("slug")), text))
    return pages


def _commit(docs_repo: Path) -> str:
    try:
        out = subprocess.run(
            ["git", "-C", str(docs_repo), "rev-parse", "HEAD"],
            check=True,
            capture_output=True,
            text=True,
        )
    except (OSError, subprocess.CalledProcessError):
        return "unknown"
    return out.stdout.strip()


def sha256(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def render(pages: List[Page], commit: str) -> Dict[str, str]:
    """The files to write under ``content/docs``, keyed by relative path."""
    manifest = {
        "source": SOURCE,
        "commit": commit,
        "site": SITE,
        "pages": [
            {
                "id": p.id,
                "title": p.title,
                "section": p.section,
                "url": p.url,
                "sha256": sha256(p.text),
            }
            for p in pages
        ],
    }
    files = {f"{p.id}.md": p.text for p in pages}
    files[MANIFEST] = json.dumps(manifest, indent=2, ensure_ascii=False) + "\n"
    return files


def _current(target: Path) -> Dict[str, str]:
    if not target.is_dir():
        return {}
    return {
        p.relative_to(target).as_posix(): p.read_text(encoding="utf-8")
        for p in target.rglob("*")
        if p.is_file()
    }


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--docs-repo", required=True, type=Path, help="reflowfy-docs checkout")
    parser.add_argument("--target", type=Path, default=TARGET, help=argparse.SUPPRESS)
    parser.add_argument("--check", action="store_true", help="exit 1 if the bundle is stale")
    args = parser.parse_args(argv)

    files = render(collect(args.docs_repo), _commit(args.docs_repo))
    current = _current(args.target)
    if args.check:
        # The commit may differ while the pages are the same: compare the pages only.
        same = {k: v for k, v in files.items() if k != MANIFEST} == {
            k: v for k, v in current.items() if k != MANIFEST
        }
        print("agent docs are up to date" if same else "agent docs are stale: run the sync")
        return 0 if same else 1

    for relative in set(current) - set(files):
        (args.target / relative).unlink()
    for relative, text in files.items():
        path = args.target / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")
    for folder in sorted(args.target.rglob("*"), reverse=True):
        if folder.is_dir() and not any(folder.iterdir()):
            folder.rmdir()
    print(f"bundled {len(files) - 1} pages from {args.docs_repo} into {args.target}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
