#!/usr/bin/env python3
"""How the way we work did since the last release: one row for docs/factory/releases.md.

    python3 scripts/factory_numbers.py --since 1.3.0 [--release 1.4.0]

Reads GitHub through `gh api`: the pull requests merged since that release's tag, the `Gates:`
line of their descriptions (`feature_gate.py summary`), the tests' runs on main, and the issues
labelled `bug`. Standard library only.
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
RELEASES = ROOT / "docs/factory/releases.md"
GATES = re.compile(r"^Gates: (\d+) review rounds, (\d+) minutes", re.M)


def api(path: str) -> Any:
    out = subprocess.run(["gh", "api", path], capture_output=True, text=True, check=True)
    return json.loads(out.stdout)


def pages(path: str, key: str | None = None) -> list[dict[str, Any]]:
    found: list[dict[str, Any]] = []
    while True:
        page = api(f"{path}&per_page=100&page={len(found) // 100 + 1}")
        rows = page[key] if key else page
        found += rows
        if len(rows) < 100:
            return found


def repository() -> str:
    url = subprocess.run(["git", "remote", "get-url", "origin"], cwd=ROOT, capture_output=True,
                         text=True, check=True).stdout.strip()
    return "/".join(re.split(r"[/:]", url.removesuffix(".git"))[-2:])


def merged_since(repo: str, since: str) -> list[dict[str, Any]]:
    """A pull request merged since then was updated since then, so older pages are not needed."""
    found: list[dict[str, Any]] = []
    for number in range(1, 100):
        rows = api(f"repos/{repo}/pulls?state=closed&base=main&sort=updated&direction=desc"
                   f"&per_page=100&page={number}")
        found += [r for r in rows if (r["merged_at"] or "") > since]
        if len(rows) < 100 or rows[-1]["updated_at"] < since:
            break
    return found


def row(release: str, pulls: list[dict[str, Any]], runs: list[dict[str, Any]],
        bugs: list[dict[str, Any]]) -> str:
    gates = [m for m in (GATES.search(p["body"] or "") for p in pulls) if m]
    def mean(group: int) -> str:
        return f"{sum(int(m.group(group)) for m in gates) / len(gates):.1f}" if gates else "–"
    red = sum(r["conclusion"] == "failure" for r in runs)
    bugs = [b for b in bugs if "pull_request" not in b]  # the issues route lists both
    return (f"| {release} | {len(pulls)} ({len(gates)}) | {len(bugs)} | {mean(1)} | {mean(2)} "
            f"| {red} of {len(runs)} |")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.partition("\n")[0])
    parser.add_argument("--since", required=True, help="the last release's tag, e.g. 1.3.0")
    parser.add_argument("--release", default="next", help="what to call the row")
    args = parser.parse_args()
    repo = repository()
    # Looked up in the list, so what was typed is never part of an address.
    published = {r["tag_name"]: r["published_at"] for r in api(f"repos/{repo}/releases?per_page=100")}
    if args.since not in published:
        parser.error(f"no release {args.since!r}; the last ones: {', '.join(list(published)[:5])}")
    since = published[args.since]
    line = row(
        args.release,
        merged_since(repo, since),
        pages(f"repos/{repo}/actions/workflows/tests.yml/runs?branch=main&event=push"
              f"&created=%3E{since}", "workflow_runs"),
        [i for i in pages(f"repos/{repo}/issues?state=all&labels=bug&since={since}")
         if i["created_at"] > since],
    )
    with RELEASES.open("a") as table:
        table.write(line + "\n")
    print(line)


if __name__ == "__main__":
    main()
