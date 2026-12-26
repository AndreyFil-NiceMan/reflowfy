---
paths:
  - "reflowfy/core/push_pipeline.py"
  - "reflowfy/core/pipeline_starts.py"
  - "reflowfy/core/start_buffer.py"
  - "reflowfy/destinations/pipeline.py"
  - "reflowfy/reflow_manager/start_poller.py"
  - "reflowfy/reflow_manager/archaeologist*.py"
---

# Push pipelines, the Archaeologist, and starting a pipeline from a job

## PushPipeline

`core/push_pipeline.py`. An `AbstractPipeline` *pulls* its records from its source; a
`PushPipeline` has them *pushed* in: `{"records": [...]}` in the `/run` body (any JSON objects).
`define_jobs` splits them into jobs of `records_per_job` (default **100**) via `plan_batch`:

- **No `define_source` (default):** each job's records are its share of the pushed records,
  verbatim (a list → `StaticSource`), and the job carries **no params of its own** — the records
  travel once, as the job's data. `fetches_by_key()` is False. The worker's per-job core
  (`job_runner._set_pushed_records`) still sets `runtime_params["pushed_records"]` to a deep copy
  of the fetched records, so transformations and `define_destination` read the job's share in
  both modes (the copy stays as pushed while steps change the records). Not when `define_jobs` is
  overridden: those jobs' records are what it built; it attaches `pushed_records` itself if it
  wants.
- **`define_source(self, records, runtime_params)` implemented:** the pushed records say what to
  fetch. It is called once per job with that job's share (`records_per_job = 1`: once per record)
  and a copy of the params holding it as `pushed_records` too; the job carries that copy minus
  `records`. Keys it adds stay with that job. `id_based_api_source` without `ids` reads
  `pushed_records`. Only a PushPipeline's takes the records: every call goes through
  `_build_source`, which still calls the form up to 1.2.0, `define_source(self, runtime_params)`,
  when the hook can be called with one argument and that is not named `records`
  (`authoring_checks.takes_pushed_records`; `check_signatures` accepts both forms). Type
  checkers accept only the new form: `_Typing.hidden_from_mypy` (`abstract_pipeline.py`) and
  `_Base` (`push_pipeline.py`) let it differ from AbstractPipeline's without an ignore comment;
  the cost is that mypy, not pyright, no longer checks AbstractPipeline's `define_source`.
- **Pushed records are passed as they were pushed**; nothing guesses their shape.
  `pipeline_destination` pushes whole ones, `{"data": {...}}`, so an id is `r["data"]["id"]`. A
  source refuses a whole record where it takes a value (`WHOLE_RECORD_HINT`): API ids, and
  Elasticsearch `terms`, which reads every key and value inside one as a term. `check_target`
  validates the target of a start on the real records (while they are unknown,
  `validate_params_alone`: without the target's own `validate_parameters`), and
  `RecordDestination._send_groups` asks every required group's `BaseDestination.check_records`
  before it sends to any: on exactly the records about to go, not when the destination is
  resolved (a rate-limited job resolves it for a trial slice, and dedup drops records later).
  `plan_slices` splits a source with its job's own params. Map:
  `docs/features/push-define-source.toml`.
- `define_jobs` overridden: owns the planning, reads `params["records"]`; `define_source` is then
  optional.
- `records` is validated as a non-empty list; declaring it in `define_parameters()` raises.
  `to_dict()` reports `type: "push"`, `records_per_job`. The worker logs `pushed_records_count`
  (never the records) in the job's `log_context`.
- `reflowfy test` previews one report per job (`Job n/N: k record(s)`);
  `reflowfy.testing.run_pipeline(records=…)`
  on a PushPipeline is the pushed input (not wrapped, planned by the pipeline).
  `reflowfy new pipeline --push` scaffolds one.
- Replaced `IdBasedPipeline` on 2026-12-08 with no alias: `input_ids` → `records`,
  `current_ids` → `pushed_records`, `current_id` removed, `ids_batch_size` (default 1) →
  `records_per_job` (default 100). Spec:
  `docs/superpowers/specs/2026-12-08-push-pipeline-and-start-pipeline.md`.
  Tests: `tests/unit/test_push_pipeline_resolve_source.py`, `test_job_planning_scale.py`,
  `test_core_gaps.py::TestPushPipeline`; E2E `tests/e2e/test_push_pipeline.py`.

## Archaeologist (a push run's records from Elasticsearch)

The console's run panel of a PushPipeline finds its records with a search
(`reflow_manager/archaeologist.py`, `ElasticSource.find_ids`, routes `GET /archaeologist/sources`,
`POST /archaeologist/search`, `POST /archaeologist/run`, all in `FORWARDED`). There is no registry
of sources, so `searchable_sources` (each once per process; a function again while it fails) offers
the functions of `sources/` modules annotated `-> BaseSource` that need no argument (no other is
called: it could do anything; `NotAnnotated` in the log) and the `ElasticSource` objects there, as a
connection only (`connection_only`). A pipeline is never offered, whatever its `define_source`
builds (decided 2026-12-24).

- **What was approved is what runs, and it never travels.** A search reads every value of the field
  on a point in time kept `KEPT_MINUTES` (30), and answers its `pit_id`, the count, a digest of the
  IDs and ten samples. The run names that search and the digest; the manager reads the values again
  there and refuses (409) other IDs (`now` is fixed in `range` clauses only) or a search that is
  gone. Closing a search waits `CLOSE_SECONDS` (2) at most, so a started run is never told as a
  failure.
- The records are the plain values, `[2838, 2839]` (not `{id_field: value}`, as in 1.2.1): each once
  (`1`, `True` and `"1"` are three), documents without it counted and left out. At most
  `MAX_DOCUMENTS` (200 000) and `SEARCH_SECONDS` (20, under the proxy's 30).
- What is typed is data: `find_ids` renders no template. An error of Elasticsearch gives its type
  and reason, never a login.
- The run is an ordinary `/run` (`run_pipeline`), its `reason` naming the search. Not for the DLQ:
  the search would be gone.
- Logs `archaeologist_searched` (`for_run`), `archaeologist_records_changed`,
  `archaeologist_search_failed`, `archaeologist_run_started`, `archaeologist_source_left_out`; no
  metric (a person's action). `ARCHAEOLOGIST_ENABLED=false` turns it off. Console:
  `components/Archaeologist.tsx`, `lib/runForm.ts` (`found`). Map:
  `docs/features/archaeologist.toml`.

## Starting a pipeline from a job: `start_pipeline`

`start_pipeline(name, *, records=None, params=None, rate_limit=None)` (`core/pipeline_starts.py`,
exported from `reflowfy`) called from a transformation or `define_destination` asks for a child
run of another pipeline **once this job succeeds**. `records=` for a `PushPipeline` (its pushed
input), params only for any other pipeline. The parent's params are not passed on.

- **Refused in `define_transformations`**, which runs before every step (`ORIGIN_DEFINE_TRANSFORMATIONS`).
- **Checked and copied at the call** (`_json_copy`: a later step changed the child's records; NaN
  and Infinity are refused, as PostgreSQL would refuse the row) (`check_target` + `request_start`):
  registered (a target not in the registry triggers one project discovery per process first —
  `reflowfy test` on one file, or a pytest that imported only the parent, had not loaded it;
  `reflowfy test path/to/file.py` itself discovers the project and offers only that file's
  pipelines, importing a file outside the project on its own), push vs not, `records`
  not inside `params`, params JSON and valid for the target (`validate_parameters` as `/run`),
  records non-empty and JSON (the error names the position, never the value), at most
  `PIPELINE_START_MAX_RECORDS` (10 000) records per run per job, and the chain no deeper than
  `PIPELINE_START_MAX_DEPTH` (10). `PipelineStartError` is a `PipelineError` and a `ValueError`,
  so no retry retries it.
- **Buffered per job** (`core/start_buffer.py`, a `ContextVar` like `count_retries`):
  `collect_starts(depth)` around the job in `execute_job`. Requests with the same (target,
  params, rate_limit) become one run, records concatenated (per-record steps: completion
  order). The retry engine enters `attempt_scope()` around every attempt, so a retried or
  `on_error="skip"`ped call asks once. Requests made in `define_destination` carry
  `ORIGIN_DEFINE_DESTINATION` and are dropped before the dedup re-resolution calls it again.
- **Saved with the job**: `JobStore._write_job_row` inserts `pipeline_starts` rows (status
  `pending`, `depth` = the job's + 1) in the transaction that marks the job `completed`, fenced
  by the claim. The row's PK is the child's execution id, `uuid5(job_id + group_key)`
  (`child_execution_id`), and the insert is `ON CONFLICT DO NOTHING`, so a job run twice starts
  each child once. A job that fails, is dropped (`SkipJob`, empty) or is fully deduplicated
  starts nothing (`pipeline_starts_dropped`); a partly deduplicated one keeps its starts.
- **Started by the manager**: `reflow_manager/start_poller.py` (`PipelineStartPoller`, every
  `PIPELINE_START_POLL_SECONDS`, 2) claims pending rows `FOR UPDATE SKIP LOCKED`, stages each
  with `start.stage_execution(..., rate_limit, parent_execution_id, depth)` and marks it
  `started` in one commit, then `start_in_background`. Runtime params are the row's params plus
  `records`. A child that cannot start (pipeline gone, params no longer valid) is marked
  `failed` with `error`; the parent job is not affected. `executions.depth` reaches the jobs as
  `metadata["pipeline_depth"]` (planner), read by the worker's `_depth_of`. The row's `records`
  are cleared when the child's plan is complete (`mark_plan_complete`; the jobs hold them then) and
  `records_count` stays. The retention sweep deletes settled rows once the parent execution is gone,
  finished `dlq_jobs` after `EXECUTION_RETENTION_HOURS` and `dlq_jobs_archive` after
  `DLQ_ARCHIVE_RETENTION_HOURS` (720; 0 keeps), in chunks (`run_requests_purged`).
- Observability: `pipelines_started` info log (`Asked to start X (n run(s), m records)`),
  `started_pipelines: {target: {runs, records}}` in the job's `stats`,
  `reflowfy_pipeline_starts_total{pipeline, target, status}` with status `requested` /
  `dropped` (worker) and `started` / `failed` (poller), `pipeline_started` /
  `pipeline_start_failed` logs on the manager. Tests: `tests/unit/test_pipeline_starts.py`,
  `test_pipeline_starts_worker.py`.

**`pipeline_destination(name, *, params=None, rate_limit=None)`** (`destinations/pipeline.py`,
exported with `PipelineDestination`) is the same thing as a destination: the records the job
sends become the pushed input of a run of that `PushPipeline`. Built (and its target checked)
in `define_destination`; `send` adds one request with origin `destination` through
`request_start` (same limits, same commit with the job); `health_check` is True;
`identity_config` is `{pipeline, params}` (not the rate limit). Returning a **bare `PushPipeline`
class** from `define_destination` (alone or in a list) is `pipeline_destination(cls.name)`
(`fan_out.as_destination` → `_push_pipeline_target`). It works in `fan_out` and from a
`@destination(per_record=True)` function: records routed to the same target and params group
into one run. Tests: `tests/unit/test_pipeline_destination.py`, the `pipeline_destination`
cases in `test_pipeline_starts_worker.py`.

**Where it shows.** `reflowfy.testing`'s `execute` wraps each job in `collect_starts()`:
`JobResult.started_pipelines` / `PipelineResult.started_pipelines` (grouped `StartRequest`s,
none for a failed or dropped job). When the records go to the capture (or are not sent), the
job's `PipelineDestination`s — found through `destinations_for` on a record destination — are
asked as their send would (`runner._would_start`), so a test and a `--dry-run` see them too.
**`reflowfy test` runs them, at the call (default since 2026-12-09).** `run_pipeline_test`
installs `start_buffer.follow_starts(follow_start)`; `request_start` calls the follower after
its checks (`StartBuffer.root().followed` keeps each request), and `follow_start` runs the
target right there as a nested preview (`run_pipeline_test(depth=…)`, the manager's params:
defaults + `records`), indented under `↳ start_pipeline → X (depth n, k records)`. Children
run one at a time per calling depth (lock, not per process: a grandchild is asked from a
child's thread while its caller waits); the cassette `Session.nested()` gives the job state
back; the depth limit is the real `PIPELINE_START_MAX_DEPTH` check (`execute(depth=)` →
`collect_starts`). While a follower is set, a per-record `timeout=` does not count the time a
followed run takes inside the call (`core/async_utils.wait_for`, used by
`RecordTransformation._call_one` and `RecordDestination._call_async`; `request_start` wraps the
follower in `timed_follow(depth)`, counted by one `FollowClock` per calling depth, a run still in
progress included). Per depth, not per call: `start_pipeline` is sync, so a child run blocks the
loop and every sibling record of that depth waits on it too. The child never trips a step's
timeout, the step's own time still does. A cancelled call cancels its work. Clocks and the per-depth locks
are process-wide, keyed by depth only: fine for one `reflowfy test` run per process, wrong for
two unrelated runs at once in one process. Each child logs `pipeline_start_followed`. A
child's failure fails the command (`BatchReport.tree_ok`, `--fail-fast` too; log
`pipeline_start_follow_failed`), not the job that asked. `start_notes(job)` compares
`JobResult.followed` with `started_pipelines` and notes (yellow, `--json` `start_notes`, log
`pipeline_start_divergent`) where production differs: calls merged into one run, or none for a
failed/dropped job or a failed step attempt. `--json` nests `children` per batch. The worker,
`reflowfy.testing.run_pipeline` and fixtures never follow (fixtures say so, log
`pipeline_start_follow_skipped`); `--no-follow-starts` restores the
old listing (`→ would start X (N records, params …)`). With it on, that line reads
`→ production would start X`. Tests: `tests/unit/test_cli_follow_starts.py`. A fixture's `expected`
holds `started_pipelines` per job
(target, params, rate limit, records) and `diff_fixture` compares it only when the fixture has
the key, so fixtures saved before it still match. `/executions/{id}/stats` has `depth` and `child_pipelines:
{counts: {status: n}, runs: [...]}` (the first 100 `pipeline_starts` rows through `public_row`,
records as a count, plus the child execution's `state`). Tests:
`tests/unit/test_pipeline_starts_surfaces.py`; E2E `tests/e2e/test_start_pipeline.py`
(`e2e_start_parent` → `e2e_start_child` with records and `e2e_start_plain_child` with params,
`e2e_start_via_destination`, `e2e_start_bad_call`); distributed + chaos
`tests/e2e_distributed/test_start_pipelines.py` (`dist_start_parent` → `dist_start_child`).
