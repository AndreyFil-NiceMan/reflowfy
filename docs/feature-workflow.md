# Feature workflow and gates

A change is done only when **every promise it makes has a proof** and **all the gates of its
lane pass on the final code**. Hooks in `.claude/settings.json` enforce it (see "The hooks"
below):

| Hook | What it does |
|---|---|
| `Stop` | Blocks the agent from finishing while a gate is missing or stale, the coverage map is incomplete, or a check was weakened. When everything else passed and the PR's CI is still running (the `pr` gate said so), it lets the agent end its turn to wait for CI. It blocks **once per state of the work** (the changed files and the list of what is missing): stopped again with nothing changed, it lets the agent stop with a loud `NOT satisfied` message. It used to block 3 times at the end of every turn, so a gate that could not pass yet (the review gate in the cloud) made every reply loop. `REFLOWFY_GATE_MAX_BLOCKS` raises the count. |
| `PreToolUse` Bash | Blocks `git push` until the gates pass (all but `pr`, which needs the push). Blocks shell writes to the gate files, and running the `hook-*` commands by hand. |
| `PreToolUse` Edit/Write | Blocks edits to `scripts/feature_gate.py`, the Claude settings files, `.github/workflows/` and `.feature-gates/`. |

A gate stamp is tied to a fingerprint of every file changed since the base branch: **any
edit after a gate passed makes every gate stale**, except an edit to prose no gate checks:
Markdown outside `reflowfy/` and `tests/` (CLAUDE.md, `.claude/rules/`, `docs/**/*.md`, a notes file) and
`graphify-out/`. Only `pr` (which needs the pushed HEAD) goes stale on those, so updating
CLAUDE.md at the end (stage 11) no longer re-runs the tests. The sync stamp is also tied to
the origin/main it checked, so main moving on makes only sync stale. Run the cheap gates
first and the expensive ones last, on the code you mean to ship, or all at once with
`run fast` (below).

```bash
python3 scripts/feature_gate.py status      # what is required, what passed, what is stale
```

**What changed is measured from where the branch left `origin/main`.** A clone that cannot
tell (no `main`, a shallow history, a `REFLOWFY_GATE_BASE` it does not have) fails every
command, the push and the stop with `cannot tell what changed`, and the message says what to
fetch or unset. It used to count as "nothing changed", which passes: a base ref that only one
clone had, set in the shared settings, switched every gate off from 2026-12-20 to 2026-12-26.
Never put `REFLOWFY_GATE_BASE` in `.claude/settings.json`; set it in the shell of the one
clone that needs it.

## Lanes

The files a change touches pick its lane; a mixed change takes the strictest and runs the gates
of every lane it is in. `status` prints it. Only the user can choose another, with
`REFLOWFY_GATE_LANE`.

| Lane | What puts a change in it | Gates |
|---|---|---|
| none | Markdown no gate checks, `graphify-out/` | none |
| small | tests, scripts, workflows, a version bump | sync, quality, unit, ci, pr |
| console | `ui/`, but for its tests | sync, console, review by someone who used the page, docs, pr |
| normal | the rest of `reflowfy/`, `reflowfy_pytest/`, `pipelines/` | sync, quality, ponytail, review, unit, ci, proof, e2e, e2e-dist, docs, pr |
| protected | dispatch, claims, leases, parking, dedup, rate limits, the job message, database columns, secrets, chart lines Kubernetes cannot change (`PROTECTED_LANE`, `HELM_FIXED` in the script) | the normal ones, and faults and second-review |

A small or console change needs no coverage map. In particular a version bump needs no tests of
its own.

## Small pull requests

The user's ruling: work is split into steps, and each step is a pull request of its own.

- **Cut it before you build.** A new feature's plan has "The steps". For any other work of more than
  one step, tell the user the steps in a line each, and start on the first; it needs no approval.
- **How big:** about 400 changed lines, added and removed, tests, docs and generated files not
  counted. See yours with `git diff --stat origin/main...HEAD`. When it grows past that, stop and cut
  what is there in two. Bigger only where it cannot be cut (a rename, a generated change): the
  description says why.
- **Where to cut:** one step does one thing. What only moves code goes first, on its own. Then what
  works without being seen (the database column, the core function), then what a user writes or sees,
  with its docs pages. Never tests in a later step than the code they prove.
- **Each step leaves `main` fit to release:** it passes its gates alone, and a user never meets half a
  feature. What is not usable yet is not exported, not in the console and not in the docs.
- **In order.** The next step starts from `main` once the one before is merged. Steps that do not
  need each other may be open side by side. The description says `Step 2 of 4`, and what comes next.
- A fix a review asks for belongs to its step. A new wish is a new step.

## Stages

A stage whose gate is not in the lane is skipped. Each stage lists what it takes in, what it produces, and its check.

### 1. Spec and coverage map
- **In:** the request.
- **First, for a new feature:** a plan that three readers checked and the user approved, as
  [factory/planning.md](factory/planning.md) says. The map names it
  (`plan = "docs/plans/<feature>.md"`) with the step it builds (`step = 1`), and `check` refuses
  a plan that is incomplete or not approved.
  Any other change says `no_plan = "<why>"`.
- **Out:** the **coverage map** `docs/features/<feature>.toml` (one per
  pull request). It lists what must hold once the change is in, one promise per entry, with
  the source files it changes, the test that proves it, and the observability (log, job stats,
  metric) per CLAUDE.md. Larger features also get a spec:
  `docs/superpowers/specs/<date>-<name>.md`.
- **Check:** `python3 scripts/feature_gate.py check`.

```toml
feature = "Kafka message headers per record"
step = 1                                # which of the plan's steps
plan = "docs/plans/kafka-headers.md"    # or: no_plan = "a bug fix: headers lost on a retry"

[[cover]]
what = "headers= as a mapping with {field} placeholders, filled per record"
crosses = "nothing"            # one process shows it: a new unit test is its proof
source = ["reflowfy/destinations/kafka.py", "reflowfy/core/record_templates.py"]
unit = ["tests/unit/test_kafka_destination_send.py::TestHeaders::test_placeholders_filled"]
e2e = ["tests/e2e/destinations/test_kafka_destination_headers.py::test_static_headers"]
# e2e: old tests will do here; they are run because they reach the changed lines.
# guards = {"tests/unit/test_x.py::test_no_headers" = "a new test of what must stay as it was"}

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
- **Each entry says what its behaviour `crosses`**, which decides the cheapest test that can
  show it. At least one test at that level or above must be new or changed in this diff:
  - `"nothing"`: one process shows it. A unit test is enough.
  - `"services"`: it needs the manager, the API or the database together. An e2e test.
  - `"workers"`: Kafka or several workers change the outcome. A distributed test.

  The reviewer judges whether it is true. An entry that changes no behaviour says
  `refactor = "<reason>"` instead, and lists the tests that were already there.
- **A new test must fail on the code before the change** (the `proof` gate). One that passes
  there is not a proof: fix it, or if it guards something that must stay as it was, list it
  under `guards` with the reason.
- **Each listed test must exist** as `<file>::[Class::]test_name` under its kind's folder
  (`tests/unit/`, `tests/e2e/`, `tests/e2e_distributed/`).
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

`docs/reference/` is what planners and their readers know of the framework, so a feature that is not
in it does not exist for them. `tests/unit/test_reference_docs.py` fails when a name an author
can import, set, implement or type is missing there.

### 2. Implement
- **In:** the plan.
- **Out:** code, and one proof per promise in the map. Run them as you go; the gates below run them again on the final code.
- **Check:** none yet. Never add `skip`/`xfail`, `# type: ignore`, `# pyright: ignore`,
  `# noqa` or `pragma: no cover`, and never touch `[tool.coverage|mypy|pyright|ruff|pytest]`
  in `pyproject.toml`. The gates reject all of these unless the user allows them
  (`REFLOWFY_GATE_ALLOW_MARKERS=1` / `REFLOWFY_GATE_ALLOW_CONFIG=1`).

### 3. Sync with main: `run sync`
- `python3 scripts/feature_gate.py run sync` fetches `origin/main` and passes only when the
  branch contains it. If it is behind: `git merge --no-edit origin/main` (never rebase or
  force-push), resolve, commit, run sync again.
- Do this **before** the other gates, so they test what will merge. Merging main after they
  passed makes every gate stale when the merge touches the feature's files (on #151 that
  cost a full re-run, about 30 minutes).
- `git push` needs it passed, so sync again right before pushing if main moved since.

### 4. Quality: `run quality`, then the ponytail review
- `python3 scripts/feature_gate.py run quality`: ruff, black (on the files you changed),
  pyright strict, mypy strict. All at zero.
- Run `/ponytail-review` (the ponytail plugin) on the diff and fix what it finds: no
  speculative abstraction, no unused knobs. A deliberate shortcut gets a
  `# ponytail: <why and the upgrade path>` comment. Write the findings and what you did
  about them to a notes file, then
  `python3 scripts/feature_gate.py run ponytail --notes <file>`.

### 5. Independent review: `run review`
- A fresh Claude (`claude -p`) that did not write the code looks for the bugs a user would meet:
  the change combined with what was there already, every way in, odd values, the other copies of
  the same rule, secrets, upgrades and restarts. It may run scripts in a temporary folder, never
  change the repository. Whether the tests prove anything is mostly the `proof` gate's work.
- A `[blocker]` names who meets the problem, or the two places that disagree, and what was seen.
  Anything else is a `[note]` and does not send the change back.
- **Where `claude -p` cannot run** (not installed, or not signed in, as in a Claude Code cloud
  container), give a subagent that did not write the change what
  `python3 scripts/feature_gate.py review-prompt` prints, have it write its report to a file, and
  run `run review --notes <file>`. The gate refuses a report that lists a blocker, or has no
  `ran:` or no `verdict: pass` line, and keeps it in `.feature-gates/review-notes.md`.
- **The docs pages too.** Write and commit them (stage 10) before the review: when the reflowfy-docs clone
  holds changed pages, the prompt names them and the reader holds them against the code. Its
  report then has a line `docs: <pages>`.
- **Rounds.** Hand in a report with blockers too: the gate keeps it, and the next prompt asks
  only whether those are fixed and what the fix itself broke. After three failed rounds in a row
  the gate stops: ask the user, with what is still open and a recommendation. Only they raise
  `REFLOWFY_REVIEW_ROUNDS`.
- **How the instructions were chosen** (2026-12-26). 29 merged changes, each holding one or more
  bugs found later (30 in all), were read by the same model with the instructions before and
  with these. Before: 10 of the known bugs, 100 blockers, 37 of them about tests. These: 11 of the
  known bugs, 97 blockers, 2 about tests. So a review finds about a third of what is there,
  whichever way it is asked; what these change is what the rest of it is about. Before changing
  the prompt again, try it on such changes.

- **A console change** is read by a subagent that opened the changed page in a browser at PC
  size and used it. Its report has a line `opened: <page> <width>x<height>`, and goes in with
  `--notes`.

### 6. Unit: `run unit`
- The whole unit suite with coverage (`fail_under` 99, line + branch), with `-n auto` as CI
  runs it (143 s serial → 51 s on 4 cores; pytest-cov combines the workers' data, so the
  report and the changed-line check are the same). The map's unit tests
  must pass, and every changed line under `reflowfy/` must be covered (the gate lists the
  `file:line`s that are not).

### 7. CI parity: `run ci`
- What `.github/workflows/tests.yml` runs that the unit gate does not, run the way CI runs
  it: `tests/cli` (with `REFLOWFY_CLI_FROM_SOURCE=1`, reflowfy from the source tree), and the
  unit suite on every other Python in the workflow's matrix (today 3.10), in an isolated uv
  environment (`uv run --isolated --python 3.10`).
- It exists because branches passed every gate here and then failed CI: #150 on a
  `tests/cli` test, others on Python 3.10's wording. SonarCloud cannot run here; the `pr`
  gate reads its result from the PR.

### 7a. Proof: `run proof`
- Checks out the code before the change in `.feature-gates/old-code`, puts this branch's
  `tests/` over it, and runs the map's new and changed tests there (but for the `guards`).
  Each must fail; one that passes or is skipped is refused. Unit tests run in this venv, e2e
  tests on a Docker stack built from the old code, distributed ones on the dev stack in
  distributed mode, so a new e2e test costs a second stack run. Take that as a reason to prove
  a promise at the cheapest level that shows it.
- A test the old code cannot even start (it, or a fixture, uses what the change adds) is let
  through, and the gate names it: it has shown nothing yet. Make sure it would fail if the
  behaviour were wrong.
- It uses the e2e containers: run it before you bring up the stack of `e2e-dist`.

### 7b. Console: `run console`
- What the `console` job on GitHub runs, in `ui/`: lint, types and build, unit tests, and the
  browser tests that need no backend, with their coverage limits (about 10 minutes).

### 8. E2E, local mode: `run e2e`
- Runs every test file the map's `e2e` tests are in, in one
  `./scripts/run_e2e_tests.sh --test-file A --test-file B …` (builds the wheel and the
  Docker stack once), and checks that every mapped test passed. Needs Docker.
- The run sets `E2E_COVERAGE_DIR`. The runner then installs coverage in the image and
  mounts the directory into the `api` and `reflow-manager` containers with
  `COVERAGE_PROCESS_START`, so the services measure themselves. The gate combines their
  data with the test process's, maps `site-packages/reflowfy/` back to `reflowfy/`, and
  lists the changed lines no e2e run reached (other than the `e2e_exempt` ones).

### 9. E2E, distributed: `run e2e-dist`
- Passes at once when the map lists no distributed test: no promise depends on Kafka or on
  several workers.
- Otherwise runs exactly the map's `e2e_dist` tests against a distributed stack, and checks that each
  one passed. A new distributed pipeline goes in `tests/e2e_distributed/pipelines/` and must be
  copied into the stack before the run. Bring one up locally as `.claude/rules/e2e.md` "Distributed E2E suite"
  describes (copy `tests/e2e_distributed/pipelines/dist_*.py` into
  `e2e_workspace/tests/e2e/test_pipelines/`, start the override files with `--build`),
  then `export E2E_DIST_MANAGER_URL=http://localhost:8002 E2E_DIST_SINK_URL=http://localhost:8090`.
  With no deployment reachable the tests skip, and a skipped mapped test fails the gate.

### 9a. Faults: `run faults` (protected lane)
- `./scripts/e2e_dev.sh test chaos`: runs go on while a worker is killed, the manager is
  restarted or stopped by SIGTERM, and PostgreSQL, Kafka or ClickHouse is away; every record is
  delivered exactly once.
- `scripts/upgrade_check.py`: the last release starts a run on the distributed stack, this
  checkout replaces its services while the run goes on, and every record arrives once. Needs
  the release tags (`git fetch --tags origin`).
- Leaves the distributed stack up.

### 9b. Second review: `run second-review --notes <file>` (protected lane)
- Another reader, who has not seen the first report, gets what
  `python3 scripts/feature_gate.py review-prompt second-review` prints. The gate refuses the
  first report handed in again, and counts this reader's rounds on their own.

### 10. User docs: `run docs`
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

### 11. Ship: push, open the PR, `run pr`
- Add what a later session needs to the rules file of its area (`.claude/rules/`, listed in
  CLAUDE.md), and a decision of the user to `docs/factory/rulings.md`. Run `graphify update .`,
  commit, then push (the push needs every gate above passed: `verify --before-push`).
- Put the line `python3 scripts/feature_gate.py summary` prints in the PR description.
- Open the PR, and the reflowfy-docs PR when the docs gate named pages; each links to the
  other, and the docs PR says to merge after this one. In a Claude Code cloud session,
  subscribe to the PR's activity.
- `python3 scripts/feature_gate.py run pr` (needs `gh`) passes when the PR for this branch
  is open at HEAD, merges cleanly, and every check on it finished green (the unit jobs,
  SonarCloud, ...). While checks still run it says so, and the `Stop` hook lets the agent end
  its turn; when CI reports, run `pr` again. A red check: fix it, push, run `pr` again.
  Don't ask the user whether to watch the PR: watching it is this stage.
- Merging is the user's, one pull request at a time: when another one merged first, merge main
  into yours and let the checks run again (`run sync`, `run pr`) before you say it is ready.
- After the merge, watch the tests on `main`. If your change broke them, repairing them comes
  before anything else.
- A fault you noticed outside this change becomes a GitHub issue, labelled `bug` when a user can
  meet it, with how to see it. It does not go in this pull request.

### 12. Done
- `python3 scripts/feature_gate.py verify` passes.

`python3 scripts/feature_gate.py run all` runs the lane's gates in order, stopping at the first
failure. Ponytail, second-review, docs and pr are separate because they need your notes / pages
/ a pushed PR.

`python3 scripts/feature_gate.py run fast [--notes <subagent review>]` runs sync, then three
strands at once: quality → unit → ci → console, e2e → proof, and review (those the change needs).
A strand stops at its first failure;
each gate's output goes to `.feature-gates/logs/<gate>.log`, and the end prints every gate's
result. e2e mostly waits on Docker, so it overlaps the CPU-bound lane: on PR 160's diff (4
cores) sync + quality, unit, ci and e2e took 227 s, against 479 s one after another before
this (and the unit gate's own 161 s serial). It works because the
e2e runner installs its wheel into a venv of its own (`.venv-e2e`), not `.venv`: it used to
force-reinstall the wheel into `.venv` while `uv run` put the source version back, so ci and
e2e broke each other when run together. e2e-dist is not in it (its stack shares the e2e
containers' names): run it after, then ponytail and docs.

## At a release

No run on GitHub needs Docker, so before the user releases, the release's thread runs on `main`:

```bash
./scripts/e2e_dev.sh test && ./scripts/e2e_dev.sh test dist && ./scripts/e2e_dev.sh test chaos
uv run --all-extras python -m scripts.upgrade_check       # a run going on while the last release is upgraded
python3 scripts/factory_numbers.py --since <last release> --release <this one>   # docs/factory/releases.md
```

The row says how these rules do: bugs found after merging, review rounds and gate minutes per pull
request, how often `main` turned red. A rule that costs minutes and moves none of the other three is
one to drop.

## Outside Claude Code

- **On GitHub** (`.github/workflows/tests.yml`), for every pull request: the Python jobs; `console`,
  which lints, type-checks, builds and tests the web console (unit tests, and the browser tests
  that need no backend, with their coverage limits; split over machines, as `console-unit` and
  `console-browser`); and `gate-check`, which runs
  `feature_gate.py check`: the length of CLAUDE.md, the rules files, the coverage map, added skip/ignore markers and changed check
  settings. The gates that need Docker or a reviewer do not run there.
- **git pre-push.** `python3 scripts/feature_gate.py install-git-hook` (once per clone) sets
  `core.hooksPath` to `scripts/git-hooks/`, whose `pre-push` runs `verify --before-push` (every gate but `pr`). Every push from
  that clone is checked, whatever tool or agent makes it. `git push --no-verify` skips it.

## For the user

- The lane decides which gates count. `REFLOWFY_GATE_LANE=small` (or another) in your shell
  before starting Claude Code chooses it for a session; `REFLOWFY_REQUIRED_GATES` leaves out
  single gates. GitHub does not know what you allowed, so its `gate-check` stays red on that
  pull request, for you to see before you merge; `run pr` lets it pass.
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
  ]
}
```
