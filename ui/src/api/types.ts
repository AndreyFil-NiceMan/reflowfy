// The console's own shapes: `live.ts` turns the API's answers (schema.ts, generated from its
// OpenAPI document) into them, so an answer of an older server is made whole in one place.
import type { ExecutionRow, JobRow } from './schema'

export type ExecutionState = ExecutionRow['state']

export type JobState = JobRow['state']

export const JOB_STATES: JobState[] = [
  'completed',
  'deduplicated',
  'running',
  'dispatched',
  'pending',
  'failed',
  'cancelled',
]

export type ExecutionMode = 'local' | 'distributed'

export type ParamType = 'str' | 'int' | 'float' | 'bool' | 'date' | 'datetime' | 'list' | 'dict'

export interface PipelineParameter {
  name: string
  type: ParamType
  required: boolean
  description: string
  default?: unknown
  /** As declared: text, numbers and booleans may be mixed. */
  choices?: unknown[]
  /** The zone the pipeline gets a datetime in, and how it is written there. */
  timezone?: string
  text_format?: string
}

export interface JobRetryConfig {
  max_retries: number
  backoff_seconds: number
  multiplier: number
  max_backoff_seconds: number
}

export interface Schedule {
  pipeline_name: string
  schedule_name: string
  cron: string
  /** The zone whose clock the cron is on. */
  timezone: string
  description: string
  enabled: boolean
  paused: boolean
  paused_at: string | null
  paused_reason: string | null
  next_run_at: string
  last_run_at: string | null
  last_execution_id: string | null
  last_state: ExecutionState | null
  params: Record<string, unknown>
  /** The next fire times, next_run_at first (`GET /schedules?upcoming=`); [] while paused. */
  upcoming_runs?: string[]
}

export interface Connector {
  type: string
  summary: string
  /** The database of an SQL source, as its connection URL names it; unset when a secret() holds the URL. */
  database?: string
}

export interface Pipeline {
  name: string
  folder: string
  kind: 'pull' | 'push'
  description: string
  source: Connector
  destination: Connector
  transformations: { name: string; mode: 'batch' | 'per_record' | 'async' }[]
  parameters: PipelineParameter[]
  /** Jobs per minute; null or 0: none. */
  rate_limit: number | null
  /** Records per minute, every worker of a run together; null or 0: none. */
  record_rate_limit: number | null
  /** The pipeline works out each run's limit from its parameters: the one above is not what a run gets. */
  computes_rate_limit: boolean
  computes_record_rate_limit: boolean
  enable_duplicate_records: boolean
  dedup_key: string | null
  job_retry: JobRetryConfig | null
  records_per_job: number | null
  /** The end-of-run hooks it defines, by name (`on_execution_failed`). */
  end_hooks: string[]
  schedules: Schedule[]
  /** The API's typed run route (POST), e.g. /pipelines/billing/orders/run. Null: it has none, as a
   * parameter of the pipeline is named like one of the route's own. */
  run_path: string | null
}

export interface ChildRun {
  execution_id: string
  pipeline_name: string
  status: 'pending' | 'started' | 'failed'
  state: ExecutionState | null
  /** null: started with parameters only. */
  records: number | null
  depth: number
  /** Why it could not be started. */
  error: string | null
}

/** A time a run lay ended, until a retry opened it again: the run as the retry found it, and what ran
 * again. Null: a retry from before that was kept. */
export interface IdlePeriod {
  ended_at: string
  reopened_at: string
  state: ExecutionState | null
  total_jobs: number | null
  jobs_completed: number | null
  jobs_failed: number | null
  /** Still running after a cancel: they ended during the retry. */
  jobs_running: number | null
  /** This many of the failed jobs, */
  jobs_requeued: number | null
  /** and this many failed records, in new jobs. */
  records_requeued: number | null
  /** The one error type those jobs were limited to; '': the jobs without one. */
  error_type: string | null
}

export interface Execution {
  execution_id: string
  pipeline_name: string
  state: ExecutionState
  /** null: not planned yet, or a run from before the manager recorded it. */
  mode: ExecutionMode | null
  /** null: not known (a live run with no parent, schedule or DLQ entry pointing at it). */
  triggered_by: Trigger | null
  created_at: string
  started_at: string | null
  completed_at: string | null
  /** From each end of the run to the retry that opened it again, oldest first. */
  idle_periods: IdlePeriod[]
  plan_complete: boolean
  total_jobs: number
  jobs: Record<JobState, number>
  jobs_retry_scheduled: number
  /** False for a live execution from before the manager kept record totals. */
  records_known: boolean
  records_in: number
  records_out: number
  records_skipped: number
  records_deduplicated: number
  /** Set aside by a step with `on_error="keep"`, and not run again yet. */
  records_failed: number
  /** Jobs per minute, and records per minute over all workers; null or 0: none. */
  rate_limit: number | null
  record_rate_limit: number | null
  /** Why it was started, as whoever started it wrote. */
  reason: string | null
  in_flight: number
  max_in_flight: number
  checkpoints_total: number
  checkpoints_done: number
  depth: number
  parent_execution_id: string | null
  /** The first 100; `child_counts` counts them all. */
  children: ChildRun[]
  child_counts: Partial<Record<ChildRun['status'], number>>
  hooks: { fired_at: string | null; finished_at: string | null; error: string | null } | null
  error_message: string | null
  runtime_params: Record<string, unknown>
  /** Jobs finished per minute, oldest first: `/stats` jobs_per_minute when live (the last 30
   * minutes); empty until /stats answers. */
  rate_history: number[]
  /** What the record rate limit did to its jobs so far; null without one, or until /stats. */
  record_rate: { jobs_waited: number; wait_seconds: number } | null
  /** The manager's `/stats` has been read: what is in flight and `rate_history` are known. A row of
   * a list says neither. */
  stats_read: boolean
}

/** What started a run: the manager's ExecutionTrigger values (executions.triggered_by). */
export type Trigger = NonNullable<ExecutionRow['triggered_by']>

export interface StepStat {
  name: string
  /** The worker's StepMode (sync, async, per_record, …); 'batch' is the demo data's. */
  mode: 'batch' | 'sync' | 'per_record' | 'async' | 'skipped' | 'route' | 'validate'
  /** null: an older worker did not count them. */
  records_in: number | null
  records_out: number | null
  duration_ms: number
  concurrency: number | null
  skip_reasons: Record<string, number>
}

/** One step of the run the row describes, as the worker timed it (tracing on or off). */
export interface TimelineStep {
  /** As a trace names it: source.fetch, transform <name>, destination.send. */
  step: string
  start_ms: number
  duration_ms: number
  /** 'skipped': the pipeline declined it, it did not run. */
  mode: string | null
  records_in: number | null
  records_out: number | null
  failed: boolean
}

export interface ErrorHistoryEntry {
  type: string
  message: string
  at: string
  /** That attempt's trace, when it was kept. */
  trace_id: string | null
}

export interface Job {
  job_id: string
  execution_id: string
  state: JobState
  /** null: read from history, which does not keep it (nor the source slice). */
  batch_number: number | null
  attempts: number
  created_at: string
  updated_at: string
  duration_ms: number | null
  error_type: string | null
  error_message: string | null
  /** Where it was raised, cut and masked. */
  error_traceback: string | null
  source: { type: string; slice: string } | null
  /** The job row's `job_payload` as the manager shows it; null where it is not kept. */
  payload: Record<string, unknown> | null
  /** Lists the job view was sent cut short (`/jobs?compact=true`): path → full length. */
  payload_truncated: Record<string, number>
  /** What `stats` is read from: the row's own JSON, or the whole attempt as the history has it.
   * null: the row holds none. Unset on the demo's jobs, which have no row. */
  stored?: unknown
  stats: {
    records_fetched: number
    /** Of a job sent in slices: by all its slices so far. */
    records_sent: number
    /** Only while a job sent in slices waits for its next one (or was cancelled then). */
    records_left?: number | null
    records_skipped: number
    records_deduplicated: number
    /** Set aside to be run again (`on_error="keep"`); not kept by the history. */
    records_failed?: number
    record_skip_reasons: Record<string, number>
    steps: StepStat[]
    /** Empty: a job of an older worker, or read from the history. */
    timeline: TimelineStep[]
    step_retries: Record<string, number>
    retry_count: number
    /** The last run's trace, kept or not; null without tracing. */
    trace_id: string | null
    error_history: ErrorHistoryEntry[]
    retry_scheduled: boolean
    retry_in_seconds: number | null
    skip_reason: string | null
    started_pipelines: Record<string, { runs: number; records: number | null }>
    destinations: number | null
    /** How many of them were optional and failed: the job went on without them. */
    destinations_failed_optional?: number | null
    /** The destination class the job sent to (several, comma-separated, for a fan-out). */
    destination_type: string | null
    /** How long a finished send took; null: not saved (a failed send, or the history). */
    send_ms: number | null
  }
}

export interface ErrorGroup {
  error_type: string
  /** What `/retry-failed?error_type=` calls the group: the type as stored, empty for the jobs
   * without one (`error_type` is then read off a message). Null until the groups are read. */
  retry_type: string | null
  message: string
  count: number
  first_seen: string
  last_seen: string
  sample_job_id: string
}

/** What a run is started with besides its parameters, now or from the DLQ. A null limit is the
 * pipeline's own, 0 lifts it. */
export interface RunOptions {
  rate_limit: number | null
  record_rate_limit: number | null
  reason: string | null
}

/** The limits to change on a run that is going on; one left out keeps its rate, 0 lifts it. */
export type LimitChange = Partial<Record<'rate_limit' | 'record_rate_limit', number>>

export interface DlqJob extends RunOptions {
  job_id: string
  pipeline_name: string
  status: 'pending' | 'completed' | 'cancelled'
  scheduled_for: string
  created_at: string
  /** Why its last try did not start, if one did not. */
  error: string | null
  job_payload: Record<string, unknown>
  execution_id: string | null
}

export interface ArchivedDlqJob extends RunOptions {
  job_id: string
  pipeline_name: string
  archived_at: string
  outcome: 'completed' | 'cancelled' | 'failed'
  error: string | null
  execution_id: string | null
  /** Live, pushed `records` are their number here (`{count: 3}`); `queuedParams` reads them. */
  job_payload: Record<string, unknown>
}

export type ServiceStatus = 'ok' | 'degraded' | 'down'

/** One part of GET /system/health: manager, postgres, kafka (distributed) or workers. */
export interface HealthComponent {
  name: string
  status: ServiceStatus
  detail: string
}

/** A worker process's row (distributed mode), as the manager judges it. */
export interface WorkerProcess {
  worker_id: string
  hostname: string
  version: string
  status: 'online' | 'stale' | 'stopped'
  started_at: string | null
  heartbeat_at: string | null
  partitions: number[]
  current_job_id: string | null
  /** Deliveries by outcome (completed, failed, redelivered, superseded, ...). */
  job_outcomes: Record<string, number>
}

/** GET /system/health. */
export interface SystemHealth {
  status: ServiceStatus
  checked_at: string | null
  mode: ExecutionMode
  components: HealthComponent[]
  workers: WorkerProcess[]
  /** The workers' and Kafka's counts; null where the manager could not read them, or has none
   * (local mode). */
  online: number | null
  busy: number | null
  partitions: number | null
}
