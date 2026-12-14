# reflowfy test

> Online: https://reflowfy.dev/cli/test

Run a pipeline in your terminal, with no Docker, Kafka or database, and see what each step did.

`reflowfy test` plans the pipeline, fetches a capped sample from its **real** source, and runs
each job through the same per-job code a worker uses: transformations, the destination's health
check and the send. It prints a report per step (`5 → 3 records (-2)`) and exits non-zero when
the run fails, so it can gate CI.

## Usage

```bash
reflowfy test PIPELINE [OPTIONS]
```

`PIPELINE` is a pipeline name (`my_pipeline`) or a file path (`src/pipelines/my_pipeline.py`).
Run it from the project root: the project's pipelines are discovered as the services do. With a
path, only that file's pipelines are offered; when the file defines several, you pick one.

## Options

| Option | Default | Description |
|---|---|---|
| `-l`, `--limit N` | `100` | Maximum records fetched. |
| `--dry-run` | off | Print the records instead of sending them. Everything else (including the source read) is real. |
| `-v`, `--verbose` | `0` | `-v` adds step timings, the runtime params and full tracebacks; `-vv` also prints every record. |
| `-p`, `--param KEY=VALUE` | | Set a parameter. Repeatable. |
| `--no-input` | off | Never prompt; fail (exit 2) if a required parameter is missing. |
| `--json` | off | Write a machine-readable report to stdout. |
| `--fail-fast` | off | For a run of several jobs (a `PushPipeline`), stop at the first failed job and exit non-zero. |
| `--follow-starts` / `--no-follow-starts` | follow | Run the pipelines a job starts (`start_pipeline`, `pipeline_destination`) at the call, or only list them. |
| `--save-fixture PATH` | | Record this run to a fixture file. Never sends. |
| `--fixture PATH` | | Replay a fixture offline and compare with its expected output. |
| `--update-fixture` | off | With `--fixture`: rewrite the expected output from the saved input. |
| `--redact FIELD` | | With `--save-fixture`: mask these fields (key or dotted path; comma-separated or repeated). |
| `--ignore FIELD` | | With `--save-fixture`: leave these fields out of the comparison (e.g. a timestamp). |
| `--freeze-step STEP` | | With `--save-fixture`: save this step's output and replay it instead of running the step (for calls that cannot be recorded). |
| `--max-body-kb N` | `256` | With `--save-fixture`: largest HTTP response stored. |

## Examples

```bash
# Interactive: prompts for parameters
reflowfy test my_pipeline

# Scripted: no prompts, parameters on the command line, no send
reflowfy test orders --no-input -p region=eu -p since=2026-12-01 --dry-run

# A whole small source, with timings
reflowfy test orders -l 100000 -v

# A pipeline file instead of a name
reflowfy test src/pipelines/orders.py

# A PushPipeline: records are a JSON parameter
reflowfy test enrich_orders -p 'records=[{"id": 1}, {"id": 2}]'

# For CI or a script: JSON report on stdout
reflowfy test orders --no-input --json -p region=eu > report.json
```

## Parameters

Values come, in order, from `-p`, then the parameter's default, then a prompt.

- `-p key=value` is coerced to the parameter's declared type. A list or dict parameter takes
  JSON (`-p 'tax_rates={"eu": 0.2}'`); a list also accepts `1,2` or `1 2` (as strings). A value
  of the wrong type exits with code 2 and `--param <name>: ...`. The plain-list form is a CLI
  convenience: `/run` and `reflowfy.testing.run_pipeline` require a real list.
- A key the pipeline does not declare is passed through with a warning (as `/run` does), so a
  typo does not go unnoticed.
- `--no-input` uses defaults and fails on a missing required parameter. Use it in scripts and CI.

**Choices and the arrow-key picker.** A parameter with choices (a `Literal[...]` type), and the
pipeline itself when a file defines several, are picked from a menu: ↑/↓ (or `k`/`j`) move,
Home/End jump, a digit jumps to that row, Enter picks, Esc cancels. The menu appears only when
both stdin and stdout are a terminal; piped input and CI get the typed prompt, which also accepts
a row number. Set `REFLOWFY_NO_MENU=1` to always use the typed prompt. `-p` and `--no-input`
never open it.

## What it runs

1. Discovers the project's pipelines and finds yours. A pipeline whose class fails to construct
   is not registered: if yours is "not found", check that it can be built.
2. Resolves the parameters and plans the jobs as the manager would. A `PushPipeline` previews one
   report per job (`Job 1/3: 100 record(s)`); hooks see the same reserved keys a worker job has
   (batch 1 of 1, a first attempt).
3. Fetches up to `--limit` records, applies each transformation and reports records in and out,
   skips with their reasons (`SkipRecord`), steps declined by `should_apply_transformation`, and
   a job dropped with `SkipJob`.
4. Health-checks and sends to the real destination, unless `--dry-run`.

`reflowfy test` reads the **real** source and lets any outside call a step makes go through.
If the source or an API is unreachable, it fails with that error. For an offline check, use
`reflowfy.testing.run_pipeline(records=...)` in pytest (see
[Testing pipelines](../testing/testing-pipelines.md)) or replay a fixture.

So prove the logic offline with `run_pipeline(records=...)`, and point `reflowfy test` at the
real service, or a local stub, for the end-to-end read: let the source take its base URL from an
environment variable (`SHOP_API_URL`) so a stub can stand in. A fixture is recorded with
`--save-fixture` against a reachable source; it cannot be written by hand. If you could not run
it against the real source, say so.

A failing step names itself, the record's position and the line. Logs are plain text (set
`LOG_JSON=true` in your shell for JSON) and use the same events as the worker, so
`LOG_DESTINATION=elastic` ships a CLI run's logs too, as `service.name: cli`.

## Exit codes

| Code | When |
|---|---|
| `0` | The run succeeded. Also when every record was skipped: read the step lines and the final `N records processed, M skipped`, not only the exit code. |
| `0` | A `PushPipeline` run where only some jobs failed (reported in yellow). Add `--fail-fast` to make that `1`. |
| `1` | The run failed (any failure of a single-job run), a fixture did not match, or a started pipeline failed. |
| `2` | A usage error: bad `-p`, missing required parameter with `--no-input`, `--update-fixture` without `--fixture`. |

## JSON output

With `--json`, stdout holds only the report; everything else (logs, anything the pipeline
prints, `console_destination` output, the command's own progress lines) goes to stderr.
A run that fails before the report (a required parameter missing with `--no-input`, a pipeline
that is not found) exits non-zero with stdout empty and the reason on stderr, so read both.

```json
{
  "pipeline": "orders",
  "params": {"region": "eu"},
  "limit": 100,
  "dry_run": true,
  "batches": [
    {
      "label": "...",
      "jobs": 1,
      "records_fetched": 5,
      "records_out": 3,
      "records_skipped": 2,
      "sent": false,
      "sent_count": 0,
      "jobs_dropped": [],
      "started_pipelines": [],
      "steps": [
        {"name": "drop_cancelled", "records_in": 5, "records_out": 3, "mode": "per_record",
         "duration_ms": 1.2, "records_skipped": 2, "skip_reasons": {"cancelled": 2}}
      ],
      "ok": true
    }
  ],
  "records_out": 3,
  "records_skipped": 2,
  "ok": true
}
```

A step's `mode` is `sync`, `async`, `per_record`, `skipped` (declined by
`should_apply_transformation`), `validate` (the `record_type` check) or `route` (a per-record
destination). A batch may also carry `error`, `children` (followed runs) and `start_notes`.

## Pipelines started by a job

When a job calls `start_pipeline(...)` or sends to a `pipeline_destination(...)`, `reflowfy test`
runs the started pipeline **right there**, as a nested preview indented under the call:

```
↳ start_pipeline → enrich_orders (depth 1, 42 records)
```

The child gets what the manager would give it (its defaults plus the records), the real depth
limit applies, and a child's failure fails the command. Where production would behave
differently, a yellow note says so: several calls merged into one run, or no run at all because
the job failed or was dropped. `--no-follow-starts` only lists them
(`→ would start enrich_orders (42 records, params …)`).

See [Chaining pipelines](../operations/chaining.md).

## Fixtures: record once, replay offline

A fixture is a JSON file holding a run's input (params, jobs), the answers to its outside calls
(HTTP, source calls, frozen step outputs) and the expected output.

```bash
# Record against the real source (nothing is sent)
reflowfy test orders -p region=eu --save-fixture tests/fixtures/orders_eu.json \
  --redact auth.token,customer.email --ignore processed_at

# Replay offline and compare
reflowfy test orders --fixture tests/fixtures/orders_eu.json

# After an intended change: rewrite the expected output, then review the diff
reflowfy test orders --fixture tests/fixtures/orders_eu.json --update-fixture
```

- The expected output is computed by replaying the fixture as saved (after `--redact`); if a
  second replay differs, recording fails and names the fields to `--ignore`.
- The file contains real data: review it before committing.
- Every file in `tests/fixtures/` is also replayed by pytest (the `reflowfy[test]` plugin).
- Fixtures do not follow started pipelines.

More in [Testing pipelines](../testing/testing-pipelines.md).
