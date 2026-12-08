# CLI test plan: the `reflowfy` command as a user runs it

Date: 2026-12-08. Status: done. Steps 1–3 are `tests/cli/` (rows 1–11), step 4 is `tests/e2e/cli/`
(`run_e2e_tests.sh cli`, in the nightly all-suite run), step 5 moved the in-process CLI tests
to `tests/unit/test_cli_*.py`.

## Why

`reflowfy/cli` is at 99% line coverage (1,040 statements, 1 missed), yet a user hit
`start_pipeline(...): no pipeline named ... is registered` from `reflowfy test path/to/file.py`,
and the bug got through. Every CLI test today has the same blind spots:

| Where | How it runs the CLI | What it cannot see |
|---|---|---|
| `tests/unit/test_cli_*.py` (~150 tests) | `typer.testing.CliRunner`, in process | discovery is **stubbed**, registry cleared by hand, `uv`/docker/kubectl mocked |
| `tests/e2e/test_cli_*.py` (72 tests) | the same `CliRunner`, in process, despite the folder | the same, plus pipelines are written inline into one temp file |

So nothing runs **the installed `reflowfy` executable, as a separate process, inside a project
made by `reflowfy init`**. That is where these failures live: what discovery imports, module
names (`pipelines.x` vs a file loaded by path), the `src/` layout, the registry starting empty,
the generated code and its starter tests, exit codes and real stdout/stderr, prompts read
from stdin.

## What we add

### Tier 1: real-CLI suite, `tests/cli/` (new, no Docker, runs on every PR)

**Harness** (`tests/cli/conftest.py`):
- `project` fixture: `reflowfy init <tmp> --no-lock` through the real executable (the venv's
  `reflowfy` entry point, `shutil.which`), once per module, then copied per test (fast).
- `cli(*args, input=None, env=None, cwd=project)` → `Result(code, out, err, json)`: runs
  `subprocess.run([reflowfy, *args])`, with `LOG_JSON=false`, no network (`HTTP(S)_PROXY` set to a
  dead port so an unexpected call fails loudly), a 60 s timeout. `json` is filled when `--json`
  was given and stdout parses.
- `write_pipeline(name, body, folder="pipelines")`: writes a module under `src/<folder>/`.
- Marker `cli`; a plain `pytest tests/cli` needs nothing but the venv.

**Matrix.** One test per row unless noted. "Both" = by name *and* by path.

1. **Global:** `--version` / `version` print `__version__`; `--help` and `<cmd> --help` exit 0
   for all 7 commands; an unknown command exits 2.
2. **`init`:**
   - the files are created, and `pyproject.toml` names reflowfy;
   - running it twice is idempotent;
   - `--name` and a custom path work;
   - **the generated project's own starter test passes under `pytest`** (subprocess in the project);
   - **`reflowfy test <starter pipeline>` passes, both by name and by path.**
3. **`new`** (`pipeline`, `pipeline --push`, `source`, `destination`, `transformation`):
   - **each generated file imports cleanly, its generated test passes, and `reflowfy test` on the
     generated pipeline passes, both by name and by path**;
   - a duplicate is refused, and so are invalid names (`Bad-Name`, `123x`, a keyword);
   - multi-word names work;
   - the generated code passes `pyright --outputjson` (templates stay typed).
4. **`test`, finding the pipeline:**
   - by name;
   - by path inside the project, including a subfolder (`pipelines/team_a/x.py`);
   - by a path outside the project;
   - an unknown name lists the registered ones;
   - a file whose import fails shows the real error;
   - a file with 2 pipelines: `--no-input` refuses (exit 1), the prompt picks one;
   - a pipeline whose `__init__` raised says why.
5. **`test`, parameters:**
   - `-p` with int, float and bool, choices, a required param missing (exit 2), and a wrong type (exit 2);
   - lists as JSON, plain (`a,b`) and objects (`{...},{...}`);
   - a declared param that isn't given → its default;
   - an undeclared param passed through with a warning;
   - prompts fed on stdin: the default on Enter, a wrong type asked again, `--no-input` never prompts.
6. **`test`, PushPipeline:**
   - records via `-p records=` (JSON, a plain list, objects) and via the prompt;
   - jobs reported as `records_per_job` batches (`Job n/N`);
   - `define_source` mode and a `define_jobs` override;
   - no records → exit 2.
7. **`test`, what the hooks see:** a pipeline that writes the runtime params it gets to its output
   (`--json`) proves that:
   - every reserved key is present (`execution_id`, `batch_number`, `total_batches`, `retry_count`,
     `is_retry`…);
   - `pushed_records` is set in default mode, and absent with a `define_jobs` override;
   - `records` never reaches a job.
8. **`test`, starting other pipelines:**
   - `start_pipeline` from a transformation, and `pipeline_destination`, **with the target in
     another file**, both by name and by path → `→ would start X (N records)` and
     `started_pipelines` in `--json`;
   - a bare `PushPipeline` class returned from `define_destination`;
   - a bad call (unknown target, records to a non-push pipeline) → the job fails with
     `PipelineStartError` and the run exits non-zero.
9. **`test`, outcomes and output:**
   - `--dry-run` sends nothing;
   - `--limit` caps the fetch;
   - `-v` and `-vv` show steps and records;
   - `--fail-fast`;
   - a `SkipRecord` and `SkipJob` are reported, and a declined step shows `not applied`;
   - a failing transformation / health check / send each gives its own message;
   - **`--json` is valid JSON with a stable key set** (snapshot of the keys, not the values);
   - **exit codes:** 0 ok, 1 failure, 2 usage error.
10. **`test`, fixtures through the executable:**
    - `--save-fixture`, then `--fixture` replays offline;
    - `--update-fixture`;
    - `--redact` keeps the value out of the file;
    - `--ignore` and `--freeze-step`;
    - a changed transformation makes the replay fail with a diff.
11. **`run` / `build` / `check` / `deploy` without their tools:**
    - with `docker`, `kubectl` or `helm` missing from `PATH`, each gives a clear message and exits 1;
    - with a fake tool on `PATH` (a script that records its argv), the exact commands are checked:
      `deploy` flags become the right `helm` values, and secrets are masked in the output.

### Tier 2: real-CLI E2E against the Docker stack (`./scripts/run_e2e_tests.sh cli`)

New suite name `cli` in the script, run on the `e2e_workspace` the script already scaffolds
(installed wheel, real `uv.lock`):
- `reflowfy test` against the stack's services, **sending** (not `--dry-run`):
  - to Kafka (consume and count the messages);
  - to the mock API;
  - from Elasticsearch and SQL sources.
- `reflowfy build` builds the three images from the scaffold. This is already exercised
  indirectly; here it gets asserted.
- `reflowfy run -d`, then the API answers `/health`, then `docker compose down`.
  Done without the `down`: the suite runs on the shared stack the other suites use, and the script
  tears it down at the end (unless `--keep-docker`).
- A PushPipeline run through `/run` with the same records as `reflowfy test`: the same jobs and the
  same output, so the preview matches production.
- Added to the nightly workflow. Not run on PRs (it needs Docker).

### Tier 3: unit tests, only where they're cheaper

- The new harness will find failures; each one gets a unit test beside the fix (as the path-mode
  fix did).
- Template rendering: every name shape (`a`, `a_b_c`, a reserved word) renders and `ast.parse`s,
  in-process and fast. Done: `tests/unit/test_cli_template_names.py` (5 kinds × 5 good names parse;
  5 bad names, keywords included, exit 2 with nothing written).
- Move the in-process "E2E" CLI tests (`tests/e2e/test_cli_*.py`) to `tests/unit/`, where they
  belong: they need no services. Then `tests/e2e` means a real stack again.

## Order

1. Harness and rows 1–3 (`init`, `new`, generated code works). This is the biggest blind spot.
2. Rows 4–8 (`test` command resolution, params, push, hooks, starts). This is where the reported
   bugs were.
3. Rows 9–11 (output contract, fixtures, tool commands).
4. Tier 2 suite and nightly wiring.
5. Move the in-process CLI tests out of `tests/e2e`.

Each step lands as its own PR, with CI green. A bug the new tests find is fixed in the same PR,
with its unit test.

## CI

- `.github/workflows/tests.yml`: a `pytest tests/cli` step after the unit tests. It needs the
  package installed: `uv sync --all-extras` already installs it editable, so the `reflowfy`
  entry point exists.
- `.github/workflows/e2e-nightly.yml`: add `run_e2e_tests.sh cli`.
- Budget: Tier 1 under 2 minutes, by creating the project once per module and running tests in
  parallel (`pytest-xdist` is not in the deps yet; add it, or keep the suite under the budget
  without it).
  Met: `pytest-xdist` is in the `dev` extra and CI runs `pytest tests/cli -n auto`, 147 tests in
  about 65 s on 4 cores (about 3 minutes serial).

## Done when

Checked at the end: every command (`version`, `init`, `new`, `test`, `run`, `build`, `check`,
`deploy`) and every `reflowfy test` option (`--max-body-kb` last, in `test_fixtures.py`) is run by
a test in `tests/cli`.


- Every command and every `reflowfy test` option appears in at least one row above, run as a
  subprocess in a scaffolded project.
- The generated code (`init`, `new …`) is proven to run, test and type-check.
- The two bugs found today (path mode not discovering the project; `pushed_records` missing in
  default mode) each have a Tier 1 test that fails on 1.1.9.

## Step 1: what the suite found (fixed in the same PR)

- `init --name X` wrote `name = "simple_test_pipeline"`, so its own "Next steps"
  (`reflowfy test X`) failed. Now the pipeline and its starter test are named X.
- Running `init` again overwrote the user's pipeline, example source/destination/transformation
  and query files. Now an existing file is kept ("Kept existing …").
- `reflowfy test` printed JSON log lines in a fresh project: the `.env` (written for the services)
  sets `LOG_JSON=true`, and the CLI loads it. Now only a `LOG_JSON` from the shell counts
  (`reflowfy.cli.SHELL_ENV`, taken before the `.env` is loaded).
- `new` and `init --name` accepted names that cannot be imported (`Bad-Name`, `123x`, `class`,
  `with space`). Now they are refused with exit 2, and nothing is written.
- The `new source|destination|transformation` stubs failed pyright strict (no annotations, an
  unused import). They are typed now, and the transformation is a `@transformation` function.
- The init panel still pointed at the removed source/destination decorators.

## Steps 2–5: what the suite found (fixed in the same PR)

- `reflowfy test --json` mixed `print()` and `console_destination` output into stdout, so the
  report could not be parsed. Now stdout holds only the report; anything else goes to stderr.
- A push run whose one job failed exited 0 (only `--fail-fast` made a failed job fatal for a
  push run). Now a failed job fails the run unless other jobs ran beside it.
- "No records provided" for a push pipeline exited 1; it is a usage error now (exit 2).
- An optional bool parameter with no default prompted forever: Enter was not an answer. Now
  Enter leaves it unset, and anything but y/n words asks again.
- `-p loud=maybe` became `True`. Now a word that is not a boolean is refused (exit 2).
- `choices` were not enforced: a value outside them was used with a warning. Now a flag exits 2
  and a prompt asks again.
- A `-p` key the pipeline does not declare was dropped silently. Now it is passed through with a
  warning naming the declared ones.
- `run`, `build`, `check` and `deploy` crashed with a traceback when docker, kubectl or helm was
  not installed. Now `require_tool` names the tool, what it is for and where to get it (exit 1).
- `check` exited 0 when kubectl failed. Now it exits with kubectl's code.
- The JSON report did not say how many jobs a batch ran, so a push preview's batches could not
  be matched to production's jobs. Batches now carry `jobs`, and the line reads
  "Fetched N records in K jobs".

Test-side notes: the unit `conftest.py` fakes the tool lookup for every test (`real_tools` marker
to opt out) and restores logging, `os.environ`, `sys.path` and the pipeline registry after each
`test_cli_*` test, which the moved tests needed to pass in random order.
