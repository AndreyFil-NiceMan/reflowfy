# Feature workflow and gates

Every change under `reflowfy/`, `reflowfy_pytest/` or `pipelines/` is a feature (or fix) and
is done only when it is **covered by unit, e2e and distributed tests** and **all required
gates pass on the final code**. Hooks in `.claude/settings.json` enforce it (see "The hooks"
below):

| Hook | What it does |
|---|---|
| `Stop` | Blocks the agent from finishing while a gate is missing or stale, the coverage map is incomplete, or a check was weakened. When everything before the approval passed and the approval is what's missing, it lets the agent stop and tells the user the feature is ready for approval. After 3 blocks in a row it lets the agent stop with a loud `NOT satisfied` message, so a gate that can't run in this environment doesn't trap the agent in a loop. |
| `UserPromptSubmit` | A message from the user that starts with `approve` approves the change (stage 5). |
| `PreToolUse` Bash | Blocks `git push` until the gates pass. Blocks `pytest` and `run_e2e_tests.sh` until the user approves. Blocks shell writes to the gate files, and running the `hook-*` commands by hand. |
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

[cover.observability]          # CLAUDE.md "Observability": what this behaviour logs,
logs = ["kafka_headers_built"] # counts and stores. Each string must appear in the code
                               # this diff added under reflowfy/.
# metrics = ['reflowfy_jobs_processed_total{status="..."}']   # an existing metric, by name
# stats = ["headers_built"]                                    # a JobStats field
# none = "pure refactor: no new outcome or decision to observe"  # instead of the three

# Optional: changed lines the e2e run cannot reach, each with a reason (15+ characters).
# e2e_exempt = {"reflowfy/destinations/kafka.py:120-124" = "broker-only error path, unit-tested"}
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
- **Every entry has an `observability` table.** It lists the `logs` events, `metrics`
  and job `stats` the behaviour added, or gives `none = "<reason>"`. A declared log or
  stat must appear in the added code. A metric must exist in `reflowfy/`. A label value
  (`name{label="value"}`) must be on an added line that counts a metric, or in
  `reflowfy/observability/` (a new `JobOutcome`). The review gate judges whether the
  `none` reason holds and whether the declared names fit the code.
- **The e2e gate checks the changed lines in the services.** Every line the diff adds or
  changes under `reflowfy/` must be run by the e2e stack (the API, the manager and the test
  process, measured with coverage inside the containers), except lines listed in
  `e2e_exempt` with a reason.

### 2. Implement
- **In:** the plan.
- **Out:** code, with unit, e2e and distributed tests added or extended. **Write the tests,
  but don't run them yet:** `pytest` and `run_e2e_tests.sh` are refused until the user
  approves (stage 5).
- **Check:** none yet. Never add `skip`/`xfail`, `# type: ignore`, `# pyright: ignore`,
  `# noqa` or `pragma: no cover`, and never touch `[tool.coverage|mypy|pyright|ruff|pytest]`
  in `pyproject.toml`. The gates reject all of these unless the user allows them
  (`REFLOWFY_GATE_ALLOW_MARKERS=1` / `REFLOWFY_GATE_ALLOW_CONFIG=1`).

### 3. Quality: `run quality`, then the ponytail review
- `python3 scripts/feature_gate.py run quality`: ruff, black (on the files you changed),
  pyright strict, mypy strict. All at zero.
- Run `/ponytail-review` (the ponytail plugin) on the diff and fix what it finds: no
  speculative abstraction, no unused knobs. A deliberate shortcut gets a
  `# ponytail: <why and the upgrade path>` comment. Write the findings and what you did
  about them to a notes file, then
  `python3 scripts/feature_gate.py run ponytail --notes <file>`.

### 4. Independent review: `run review`
- A fresh Claude (`claude -p`) that did not write the code reads the diff, the coverage map
  and CLAUDE.md, with read-only tools (Read, Grep, Glob, `git diff/log/show/status`). It
  answers with a verdict and findings; any `blocker` fails the gate. It checks that the
  mapped tests really exercise the behaviour (not `assert True`), that the observability
  claims match the code, and that CLAUDE.md's rules hold. The findings are in
  `.feature-gates/review.json`. A run takes about 20 s to a few minutes and costs API
  usage. `REFLOWFY_REVIEW_MODEL` picks the model.

### 5. The user's approval
- **The agent stops here.** It summarizes the change for the user: what it does, the files,
  the coverage map, the observability, and anything the review flagged. Then it ends its
  turn. The `Stop` hook lets it stop at this point (it does not block) and tells the user the
  feature is ready for approval.
- **The user approves by sending a message that starts with `approve`** (for example
  `approve` or `approve, but rename the flag`). A `UserPromptSubmit` hook stamps the approval
  to the code as it stands. Only a message the user types reaches that hook, so an agent
  cannot approve for them.
- **Until then nothing runs tests:** `run unit`/`e2e`/`e2e-dist`/`docs` fail, and `pytest`
  and `run_e2e_tests.sh` are refused.
- **What keeps the approval:** a change under `tests/` (fixing a test after a failing run).
  Any other change, to source, the coverage map or anything else, needs approving again.

### 6. Unit: `run unit`
- The whole unit suite with coverage (`fail_under` 99, line + branch). The map's unit tests
  must pass, and every changed line under `reflowfy/` must be covered (the gate lists the
  `file:line`s that are not).

### 7. E2E, local mode: `run e2e`
- Runs every test file the map's `e2e` tests are in, in one
  `./scripts/run_e2e_tests.sh --test-file A --test-file B …` (builds the wheel and the
  Docker stack once), and checks that every mapped test passed. Needs Docker.
- The run sets `E2E_COVERAGE_DIR`. The runner then installs coverage in the image and
  mounts the directory into the `api` and `reflow-manager` containers with
  `COVERAGE_PROCESS_START`, so the services measure themselves. The gate combines their
  data with the test process's, maps `site-packages/reflowfy/` back to `reflowfy/`, and
  lists the changed lines no e2e run reached (other than the `e2e_exempt` ones).

### 8. E2E, distributed: `run e2e-dist`
- Runs exactly the map's `e2e_dist` tests against a distributed stack, and checks that each
  one passed. A new distributed pipeline goes in `tests/e2e_distributed/pipelines/` and must be
  copied into the stack before the run. Bring one up locally as CLAUDE.md "Distributed E2E suite"
  describes (copy `tests/e2e_distributed/pipelines/dist_*.py` into
  `e2e_workspace/tests/e2e/test_pipelines/`, start the override files with `--build`),
  then `export E2E_DIST_MANAGER_URL=http://localhost:8002 E2E_DIST_SINK_URL=http://localhost:8090`.
  With no deployment reachable the tests skip, and a skipped mapped test fails the gate.

### 9. User docs: `run docs`
- The user-facing docs live in the **reflowfy-docs** repository (a Docusaurus site:
  `docs/getting-started/`, `docs/core-concepts/`, `docs/sources/`, `docs/destinations/`,
  `docs/cli/`, `docs/deployment/`). Ask whether a user would read about this change: a new
  option, parameter, CLI flag, behaviour change, error or default.
- **If so:** update the pages on a branch of reflowfy-docs, commit, push the branch (open a
  PR there if the user wants one), then
  `python3 scripts/feature_gate.py run docs --pages docs/sources/sql.md,docs/cli/test.md`.
  The gate checks that each page changed in a commit on that branch (against its `main`),
  has no uncommitted edits, and that a remote branch has the commit.
- **If not:** `run docs --none "<why nothing a user reads changed>"`, for example an internal
  refactor or a test-only fix. The reason is recorded in the stamp; the user sees it in
  `status`.
- The gate looks for the docs clone at `../reflowfy-docs` (beside this repo) or at
  `REFLOWFY_DOCS_DIR`.

### 10. Done
- `python3 scripts/feature_gate.py verify` passes. Update CLAUDE.md for anything a future
  agent needs, run `graphify update .`, commit, push.

`python3 scripts/feature_gate.py run all` runs quality → review before the approval, and
unit → e2e → e2e-dist after it, stopping at the first failure. Ponytail and docs are separate
because they need your notes / pages.

## Outside Claude Code

- **git pre-push.** `python3 scripts/feature_gate.py install-git-hook` (once per clone) sets
  `core.hooksPath` to `scripts/git-hooks/`, whose `pre-push` runs `verify`. Every push from
  that clone is checked, whatever tool or agent makes it. `git push --no-verify` skips it.

## For the user

- Which gates are required: `REFLOWFY_REQUIRED_GATES` in `.claude/settings.json` `env`.
  Drop one for a session, e.g. a refactor with no distributed behaviour, by setting the
  variable in your shell before starting Claude Code.
- These hooks are guardrails, not a sandbox. An agent that is determined to get round them
  can (it has a shell). They stop the usual shortcuts: finishing with tests unrun, skipping
  a failing test, loosening the type checker, or pushing red code.
- The ponytail gate records that a review happened. It cannot prove the review was any
  good, so read the notes (`.feature-gates/ponytail-review.md`).

## The hooks

They are on: `.claude/settings.json` has this `hooks` block. No agent can change the gates
while it is there, including this script, the settings files and the workflows. To change
them, edit them yourself (for example on GitHub), or switch the hooks off for one clone with
`"disableAllHooks": true` in `.claude/settings.local.json`, which you write yourself.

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
  ],
  "UserPromptSubmit": [
    {"hooks": [{"type": "command",
                "command": "python3 \"$CLAUDE_PROJECT_DIR/scripts/feature_gate.py\" hook-prompt"}]}
  ]
}
```
