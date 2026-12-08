# Feature workflow and gates

Every change under `reflowfy/`, `reflowfy_pytest/` or `pipelines/` is a feature (or fix) and
is done only when it is **covered by unit, e2e and distributed tests** and **all required
gates pass on the final code**. Hooks in `.claude/settings.json` enforce it once they're
switched on (see "Turning the hooks on" below):

| Hook | What it does |
|---|---|
| `Stop` | Blocks the agent from finishing while a gate is missing or stale, the coverage map is incomplete, or a check was weakened. After 3 blocks in a row it lets the agent stop with a loud `NOT satisfied` message, so a gate that can't run in this environment doesn't trap the agent in a loop. |
| `PreToolUse` Bash | Blocks `git push` until the gates pass. Blocks shell writes to the gate files. |
| `PreToolUse` Edit/Write | Blocks edits to `scripts/feature_gate.py`, the Claude settings files, `.github/workflows/` and `.feature-gates/`. |

A gate stamp is tied to a fingerprint of every file changed since the base branch: **any
edit after a gate passed makes every gate stale.** Run the cheap gates first and the
expensive ones last, on the code you mean to ship.

```bash
python3 scripts/feature_gate.py status      # what is required, what passed, what is stale
```

## Stages

Each stage lists what it takes in, what it produces, and its check.

### 1. Spec and coverage map
- **In:** the request.
- **Out:** a short plan, and the **coverage map** `docs/features/<feature>.toml` (one per
  feature branch). It names, for each behaviour, the source files it changes and the unit, e2e
  and distributed tests that prove it, plus the observability (log, job stats, metric) per
  CLAUDE.md. Larger features also get a spec: `docs/superpowers/specs/<date>-<name>.md`.
- **Check:** the user agrees with the plan before you build anything big.

```toml
feature = "Kafka message headers per record"

[[cover]]
what = "headers= as a mapping with {field} placeholders, filled per record"
source = ["reflowfy/destinations/kafka.py", "reflowfy/core/record_templates.py"]
unit = ["tests/unit/test_kafka_destination_send.py::TestHeaders::test_placeholders_filled"]
e2e = ["tests/e2e/destinations/test_kafka_destination_headers.py::test_static_headers"]
e2e_dist = ["tests/e2e_distributed/test_abstract_pipelines.py::test_kafka_headers_delivered"]
```

The gates enforce the map:
- **Every changed `.py` file** under `reflowfy/`, `reflowfy_pytest/` or `pipelines/` must be
  a `source` in some entry.
- **Each entry lists tests of all three kinds.** Each test must exist as
  `<file>::[Class::]test_name` under its kind's folder (`tests/unit/`, `tests/e2e/`,
  `tests/e2e_distributed/`).
- **At least one test of each kind per entry is new or changed in this diff.** Pointing at
  old tests is not proof.
- **Every listed test must run and pass.** A skipped test counts as not passing.
- **The unit gate checks the changed lines too.** Every line the diff adds or changes under
  `reflowfy/` must be run by the unit suite, and every changed branch taken both ways,
  whatever the overall 99% says.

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
- The whole unit suite with coverage (`fail_under` 99, line + branch). The map's unit tests
  must pass, and every changed line under `reflowfy/` must be covered (the gate lists the
  `file:line`s that are not).

### 5. E2E, local mode: `run e2e`
- Runs each test file the map's `e2e` tests are in through
  `./scripts/run_e2e_tests.sh --test-file` (builds the wheel and the Docker stack), and
  checks that every mapped test passed. Needs Docker.

### 6. E2E, distributed: `run e2e-dist`
- Runs exactly the map's `e2e_dist` tests against a distributed stack, and checks that each
  one passed. A new distributed pipeline goes in `tests/e2e_distributed/pipelines/` and must be
  copied into the stack before the run. Bring one up locally as CLAUDE.md "Distributed E2E suite"
  describes (copy `tests/e2e_distributed/pipelines/dist_*.py` into
  `e2e_workspace/tests/e2e/test_pipelines/`, start the override files with `--build`),
  then `export E2E_DIST_MANAGER_URL=http://localhost:8002 E2E_DIST_SINK_URL=http://localhost:8090`.
  With no deployment reachable the tests skip, and a skipped mapped test fails the gate.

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

## Turning the hooks on

The hooks are not in `.claude/settings.json` yet. Without them the gates are advice: an agent
can still run `verify`, but nothing stops it from finishing or pushing. To enforce them, add
this beside `"env"` in `.claude/settings.json`:

```json
"hooks": {
  "PreToolUse": [
    {"matcher": "Edit|Write|MultiEdit|NotebookEdit",
     "hooks": [{"type": "command",
                "command": "python3 \"$CLAUDE_PROJECT_DIR/scripts/feature_gate.py\" hook-edit"}]},
    {"matcher": "Bash",
     "hooks": [{"type": "command",
                "command": "python3 \"$CLAUDE_PROJECT_DIR/scripts/feature_gate.py\" hook-bash"}]}
  ],
  "Stop": [
    {"hooks": [{"type": "command",
                "command": "python3 \"$CLAUDE_PROJECT_DIR/scripts/feature_gate.py\" hook-stop",
                "timeout": 60}]}
  ]
}
```

Once they're on, no agent can change the gates, including this script and the settings files.
To change them later, edit them yourself, for example on GitHub, or remove the `hooks` block
first.
