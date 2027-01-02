#!/usr/bin/env python3
"""Upgrade the last release to this checkout while a run is going (the `faults` gate).

    uv run --all-extras python -m scripts.upgrade_check [--from 1.3.0]

Starts the last release on the distributed e2e stack, so it makes the database, begins a run,
then replaces the manager, the API and the workers with this checkout's, keeping PostgreSQL. The
run must end `completed` with every record delivered exactly once, and a new run must too.

The delivery sink is a container of its own here: the stack's is replaced with the services, and
its ledger is in memory. Ends with this checkout's distributed stack up.
"""

from __future__ import annotations

import argparse
import fcntl
import os
import re
import shutil
import subprocess
import sys
import time
from pathlib import Path
from typing import IO

import httpx

from tests.e2e_distributed.helpers import Manager, Sink, assert_exactly_once

ROOT = Path(__file__).resolve().parent.parent
OLD = ROOT / ".feature-gates" / "last-release"
SINK = "reflofy-e2e-upgrade-sink"
SINK_URL = "http://localhost:8094"
LOCK = Path.home() / ".cache/reflowfy/e2e.lock"  # E2E_LOCK in scripts/e2e_lib.sh
NETWORK = "e2e_workspace_reflowfy-network"
PIPELINE = "dist_abstract"
RECORDS = 1500
RATE = 600  # jobs a minute: 150 s for the run, longer than the switch takes


def releases() -> list[str]:
    """Every release tag of this clone, oldest first."""
    tags = subprocess.run(["git", "tag"], cwd=ROOT, capture_output=True, text=True, check=True)
    found = [t for t in tags.stdout.split() if re.fullmatch(r"\d+\.\d+\.\d+", t)]
    if not found:
        sys.exit("no release tag in this clone: run `git fetch --tags origin`")
    return sorted(found, key=lambda t: [int(n) for n in t.split(".")])


def stack(checkout: Path, *args: str) -> None:
    # Each checkout's script finds its own venv and code.
    env = {k: v for k, v in os.environ.items()
           if k not in ("VIRTUAL_ENV", "UV_PROJECT_ENVIRONMENT", "PYTHONPATH")}
    print(f"\n({checkout.name}) $ scripts/e2e_dev.sh {' '.join(args)}", flush=True)
    subprocess.run(["./scripts/e2e_dev.sh", *args], cwd=checkout, env=env, check=True)


def hold_the_stack() -> IO[str]:
    """Keep other e2e runs of this machine out until the whole check is over."""
    LOCK.parent.mkdir(parents=True, exist_ok=True)
    lock = LOCK.open("a")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        print(f"the e2e stack is in use; waiting for: {LOCK.read_text().strip()}", flush=True)
        fcntl.flock(lock, fcntl.LOCK_EX)
    lock.truncate(0)
    lock.write(f"upgrade_check.py, process {os.getpid()}, in {ROOT}\n")
    lock.flush()
    os.environ["E2E_LOCK_HELD"] = "1"
    return lock


def remove_old() -> None:
    subprocess.run(["git", "worktree", "remove", "--force", str(OLD)], cwd=ROOT,
                   capture_output=True, check=False)
    shutil.rmtree(OLD, ignore_errors=True)
    subprocess.run(["git", "worktree", "prune"], cwd=ROOT, check=True)


def start_sink() -> None:
    subprocess.run(["docker", "rm", "-f", SINK], capture_output=True, check=False)
    image = subprocess.run(["docker", "inspect", "-f", "{{.Config.Image}}", "reflofy-e2e-worker"],
                           capture_output=True, text=True, check=True).stdout.strip()
    subprocess.run(["docker", "run", "-d", "--name", SINK, "--network", NETWORK,
                    "-p", "8094:8080", "-v", f"{ROOT}/tests:/app/tests:ro", image,
                    "python", "/app/tests/e2e_distributed/sink/server.py"], check=True)
    for _ in range(60):
        try:
            if httpx.get(f"{SINK_URL}/health", timeout=2).status_code == 200:
                return
        except httpx.HTTPError:
            pass
        time.sleep(0.5)
    sys.exit("the sink did not start")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    known = releases()
    parser.add_argument("--from", dest="release", choices=known, default=known[-1])
    # The tag as git names it, not the text that was typed.
    release = known[known.index(parser.parse_args().release)]

    lock = hold_the_stack()
    remove_old()
    subprocess.run(["git", "worktree", "add", "--quiet", "--detach", str(OLD), release],
                   cwd=ROOT, check=True)
    try:
        # Prepare this checkout's side first: a workspace made during the switch would take
        # the old one's volumes down. The volumes go, so the release makes its own tables.
        stack(ROOT, "up", "--distributed")
        stack(ROOT, "down")
        stack(OLD, "up", "--distributed")
        start_sink()

        manager, sink = Manager("http://localhost:8002"), Sink(SINK_URL)
        to = {"sink_url": f"http://{SINK}:8080"}
        version = manager.http.get("/health").json()["version"]
        run = manager.run(PIPELINE, {"run": "upgraded", "total": RECORDS, "per_job": 1, **to},
                          rate_limit=RATE)
        manager.wait_jobs(run, at_least=20)

        stack(ROOT, "up", "--distributed")
        stats = manager.stats(run)
        if stats["state"] != "running":
            sys.exit(f"the run was over before the upgrade was ({stats['state']}): it tests nothing")
        print(f"upgraded {version} -> {manager.http.get('/health').json()['version']} with "
              f"{stats['jobs_completed']} of {stats['total_jobs']} jobs done", flush=True)

        stats = manager.wait(run, timeout=900)
        assert stats["state"] == "completed", stats
        assert_exactly_once(sink, "upgraded", range(1, RECORDS + 1))

        after = manager.run(PIPELINE, {"run": "after", "total": 50, "per_job": 5, **to})
        assert manager.wait(after, timeout=300)["state"] == "completed"
        assert_exactly_once(sink, "after", range(1, 51))
        print(f"\nthe run begun on {version} ended on this checkout: {RECORDS} records, each once")
        return 0
    finally:
        subprocess.run(["docker", "rm", "-f", SINK], capture_output=True, check=False)
        remove_old()
        lock.close()


if __name__ == "__main__":
    sys.exit(main())
