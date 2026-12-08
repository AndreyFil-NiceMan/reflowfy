# Feature workflow and gates

Every change under `reflowfy/`, `reflowfy_pytest/` or `pipelines/` is a feature (or fix) and
is done only when **all required gates pass on the final code**. Hooks in
`.claude/settings.json` enforce it:

| Hook | What it does |
|---|---|
| `Stop` | Blocks the agent from finishing while a gate is missing or stale, or a check was weakened. After 3 blocks in a row it lets the agent stop with a loud `NOT satisfied` message, so a gate that can't run in this environment doesn't trap the agent in a loop. |
| `PreToolUse` Bash | Blocks `git push` until the gates pass. Blocks shell writes to the gate files. |
| `PreToolUse` Edit/Write | Blocks edits to `scripts/feature_gate.py`, `.claude/settings.json`, `.github/workflows/` and `.feature-gates/`. |

A gate stamp is tied to a fingerprint of every file changed since the base branch: **any
edit after a gate passed makes every gate stale.** Run the cheap gates first and the
expensive ones last, on the code you mean to ship.

```bash
python3 scripts/feature_gate.py status      # what is required, what passed, what is stale
```

## Stages

Each stage lists what it takes in, what it produces, and its check.

### 1. Spec
- **In:** the request.
- **Out:** a short plan naming the unit tests, the `tests/e2e` test and the
  `tests/e2e_distributed` test that will prove the feature, and the observability (log, job
  stats, metric) per CLAUDE.md. Larger features: `docs/superpowers/specs/<date>-<name>.md`.
- **Check:** the user agrees with the plan before you build anything big.

### 2. Implement
- **In:** the plan.
- **Out:** code, with unit, e2e and distributed tests added or extended.
- **Check:** none yet. Never add `skip`/`xfail`, `# type: ignore`, `# pyright: ignore`,
  `# noqa` or `pragma: no cover`, and never touch `[tool.coverage|mypy|pyright|ruff|pytest]`
  in `pyproject.toml`. The gates reject all of these unless the user allows them
  (`REFLOWFY_GATE_ALLOW_MARKERS=1` / `REFLOWFY_GATE_ALLOW_CONFIG=1`).

### 3. Quality: `run quality`, then the ponytail review
- `python3 scripts/feature_gate.py run quality`: ruff, black (on the files you changed),
  pyright strict, mypy strict. Same as CI, all at zero.
- Run `/ponytail-review` (the ponytail plugin) on the diff and fix what it finds: no
  speculative abstraction, no unused knobs. A deliberate shortcut gets a
  `# ponytail: <why and the upgrade path>` comment. Write the findings and what you did
  about them to a notes file, then
  `python3 scripts/feature_gate.py run ponytail --notes <file>`.
  Do this before the test stages, because a change made here makes them stale.

### 4. Unit: `run unit`
- The whole unit suite with coverage (`fail_under` 99, line + branch). The diff must change
  something under `tests/unit/`.

### 5. E2E, local mode: `run e2e`
- Runs every `tests/e2e/**/test_*.py` file the diff changed through
  `./scripts/run_e2e_tests.sh --test-file` (builds the wheel and the Docker stack).
  Needs Docker. At least one test must pass, and a suite that only skipped fails.

### 6. E2E, distributed: `run e2e-dist`
- Runs every `tests/e2e_distributed/test_*.py` file the diff changed (`-m "not chaos"`)
  against a distributed stack. Bring one up locally as CLAUDE.md "Distributed E2E suite"
  describes (copy `tests/e2e_distributed/pipelines/dist_*.py` into
  `e2e_workspace/tests/e2e/test_pipelines/`, start the override files with `--build`),
  then `export E2E_DIST_MANAGER_URL=http://localhost:8002 E2E_DIST_SINK_URL=http://localhost:8090`.
  A suite that skipped everything (no deployment reachable) fails.

### 7. Done
- `python3 scripts/feature_gate.py verify` passes. Update CLAUDE.md for anything a future
  agent needs, run `graphify update .`, commit, push.

`python3 scripts/feature_gate.py run all` runs quality → unit → e2e → e2e-dist in order and
stops at the first failure. Ponytail is separate because it needs your review notes.

## For the user

- Which gates are required: `REFLOWFY_REQUIRED_GATES` in `.claude/settings.json` `env`.
  Drop one for a session, e.g. a refactor with no distributed behaviour, by setting the
  variable in your shell before starting Claude Code.
- These hooks are guardrails, not a sandbox. An agent that is determined to get round them
  can (it has a shell). They stop the usual shortcuts: finishing with tests unrun, skipping
  a failing test, loosening the type checker, or pushing red code.
- The ponytail gate records that a review happened. It cannot prove the review was any
  good, so read the notes (`.feature-gates/ponytail-review.md`).
