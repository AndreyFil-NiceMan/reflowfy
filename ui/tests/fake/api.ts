// A deployment in memory: the routes the console calls on the API, answered the way the API
// answers them. Every answer is typed by the generated contract (src/api/schema.ts), so a row
// here cannot say less, or other, than the API does. Every request is kept in `calls`, so a test
// can say what the console sent. The unit tests answer `fetch` with it (tests/unit/fakeApi.ts), the
// browser tests a real HTTP server (tests/e2e/server.ts).
import type * as A from '../../src/api/schema'
import type { RecordSearch } from '../../src/api/live'
import { stringify } from '../../src/lib/exactJson'

type Row = Record<string, unknown>

export interface Call {
  method: string
  path: string
  query: Record<string, string>
  /** `pipeline` may be repeated: every value of it. */
  pipelines: string[]
  /** And `error_type`, of a run's jobs. */
  errorTypes: string[]
  body: unknown
  /** The body as it was sent: a number too large for JavaScript is changed in `body`. */
  text: string | null
  auth: string | null
}

export const ago = (minutes: number) => new Date(Date.now() - minutes * 60_000).toISOString().replace('Z', '')

export function execution(over: Partial<A.ExecutionRow> = {}): A.ExecutionRow {
  return {
    execution_id: 'e-run-0001',
    pipeline_name: 'orders_sync',
    state: 'running',
    total_jobs: 10,
    jobs_dispatched: 6,
    jobs_completed: 4,
    jobs_failed: 0,
    deduplicated_jobs: 0,
    created_at: ago(5),
    updated_at: ago(1),
    completed_at: null,
    error_message: null,
    rate_limit: null,
    record_rate_limit: null,
    reason: null,
    no_data: false,
    parent_execution_id: null,
    depth: 0,
    mode: 'distributed',
    plan_complete: true,
    records_in: 400,
    records_out: 390,
    records_skipped: 10,
    records_deduplicated: 0,
    records_failed: 0,
    hooks_fired_at: null,
    hooks_finished_at: null,
    hook_error: null,
    ...over,
  }
}

const checkpoint = (batch_number: number, state: A.Checkpoint['state']): A.Checkpoint => ({
  batch_number,
  total_jobs: 5,
  pending: state === 'pending' ? 5 : 0,
  completed: state === 'completed' ? 5 : 2,
  failed: 0,
  state,
})

export function stats(e: A.ExecutionRow, over: Partial<A.ExecutionStats> = {}): A.ExecutionStats {
  // Jobs no worker has finished: at most two of them running, or all cancelled once the run ended.
  const left = Math.max(0, e.total_jobs - e.jobs_completed - e.jobs_failed)
  const ended = ['completed', 'failed', 'cancelled'].includes(e.state)
  const running = ended ? 0 : Math.min(2, left)
  return {
    ...e,
    jobs_pending: ended ? 0 : left - running,
    jobs_running: running,
    jobs_cancelled: ended ? left : 0,
    jobs_retry_scheduled: 0,
    max_in_flight: 1000,
    jobs_per_minute: Array<number>(30).fill(0),
    current_checkpoint: 1,
    checkpoints: [checkpoint(0, 'completed'), checkpoint(1, 'in_progress')],
    child_pipelines: { counts: {}, runs: [] },
    hooks: { fired_at: e.hooks_fired_at ?? null, finished_at: e.hooks_finished_at ?? null, error: e.hook_error ?? null },
    runtime_params: { region: 'eu' },
    ...over,
  }
}

/** One record a step with `on_error="keep"` set aside, still waiting. */
export function failedRecord(position: number, over: Partial<A.FailedRecord> = {}): A.FailedRecord {
  return {
    job_id: 'j-0001-aaaa',
    position,
    record_key: `order_id ${position}`,
    transformation: 'look_up',
    error_type: 'TimeoutError',
    error_message: `Transformation 'look_up' failed: record ${position + 1} (order_id ${position}): TimeoutError: timed out after 10s`,
    created_at: ago(2),
    retry_job_id: null,
    ...over,
  }
}

/** GET /system/health of a distributed deployment: two workers online (one busy), one stale,
 * and partition 2 held by nobody. */
export function systemHealth(over: Partial<A.SystemHealth> = {}): A.SystemHealth {
  const worker = (id: string, status: A.WorkerRow['status'], partitions: number[], job: string | null, beat: number): A.WorkerRow => ({
    worker_id: `${id}:1:abcd1234`,
    hostname: id,
    pid: 1,
    version: '9.9.9',
    heartbeat_seconds: 10,
    started_at: ago(60),
    heartbeat_at: ago(beat),
    stopped_at: null,
    partitions,
    current_job_id: job,
    current_execution_id: job ? 'e-run-0001' : null,
    job_outcomes: status === 'stale' ? { completed: 41 } : { completed: 41, failed: 2, redelivered: 1 },
    status,
  })
  return {
    status: 'degraded',
    checked_at: ago(0),
    mode: 'distributed',
    components: [
      { name: 'manager', status: 'ok', detail: 'reflow-manager 9.9.9', version: '9.9.9', failed_components: [] },
      { name: 'postgres', status: 'ok', detail: '31 of 200 connections · 1.2 ms', connections: 31, max_connections: 200 },
      {
        name: 'kafka',
        status: 'ok',
        detail: 'reflow.jobs lag 2,184 over 3 partitions',
        lag: 2184,
        partitions: [0, 1, 2].map((p) => ({ partition: p, lag: p === 2 ? 2184 : 0 })),
      },
      { name: 'workers', status: 'degraded', detail: '2 online · 1 busy · 1 stale · partition 2 held by no worker', online: 2, busy: 1, stale: 1 },
    ],
    workers: [worker('worker-a', 'online', [0], 'j-0042', 0.05), worker('worker-b', 'online', [1], null, 0.1), worker('worker-c', 'stale', [2], null, 3)],
    ...over,
  }
}

export const PIPELINE: A.ListedPipeline = {
  name: 'orders_sync',
  kind: 'pull',
  folder: 'sales',
  run_path: '/pipelines/sales/orders_sync/run',
  description: 'Orders from the shop database to Kafka',
  parameters: [
    // The type names the API sends (Parameter._TYPE_NAMES): JSON's, not Python's.
    { name: 'region', type: 'string', required: true, description: 'Region code', choices: ['eu', 'us'] },
    { name: 'limit', type: 'integer', required: false, default: 100, description: 'Rows per job' },
    { name: 'tags', type: 'array', required: false, description: 'Tags to stamp' },
    { name: 'filters', type: 'object', required: false, description: 'Extra filters' },
  ],
  rate_limit: 120,
  record_rate_limit: null,
  config: {},
  transformations: ['add_tax', 'stamp'],
  steps: [
    { name: 'add_tax', mode: 'sync' },
    { name: 'stamp', mode: 'per_record' },
  ],
  source: { type: 'SqlSource', config: { connection_url: '***', query: 'SELECT * FROM orders', id_column: 'id', params: {} } },
  destination: { type: 'KafkaDestination' },
  computes_rate_limit: false,
  computes_record_rate_limit: false,
  has_end_hook: true,
  end_hooks: ['on_execution_complete', 'on_execution_failed'],
  enable_duplicate_records: false,
  dedup_key: 'order_id',
  job_retry: { max_retries: 2, backoff_seconds: 30, multiplier: 2, max_backoff_seconds: 600, retry_on: ['reflowfy.destinations.base.DestinationError'], never_retry: [] },
  schedules: [{ name: 'nightly', cron: '0 2 * * *', params: { region: 'eu' } }],
  is_scheduled: true,
  runtime_parameters: ['region', 'limit', 'tags', 'filters'],
}

export const PUSH_PIPELINE: A.ListedPipeline = {
  name: 'enrich_users',
  kind: 'push',
  folder: '',
  run_path: '/pipelines/enrich_users/run',
  description: '',
  // A PushPipeline declares `records` itself; the API lists it with the others.
  parameters: [
    { name: 'records', type: 'array', required: true, description: 'The records to process: a list of JSON objects, split into jobs.' },
    { name: 'ratio', type: 'number', required: false, default: 0.5, description: 'Share to enrich' },
  ],
  rate_limit: null,
  transformations: [],
  steps: [],
  source: null,
  destination: null,
  computes_rate_limit: false,
  computes_record_rate_limit: false,
  has_end_hook: false,
  end_hooks: [],
  enable_duplicate_records: true,
  dedup_key: null,
  job_retry: null,
  schedules: [],
  is_scheduled: false,
  type: 'push',
  records_per_job: 50,
  runtime_parameters: ['records', 'ratio'],
}

export const SCHEDULE: A.ScheduleRow = {
  pipeline_name: 'orders_sync',
  schedule_name: 'nightly',
  cron_expression: '0 2 * * *',
  enabled: true,
  paused: false,
  paused_at: null,
  paused_reason: null,
  next_run_at: new Date(Date.now() + 3_600_000).toISOString().replace('Z', ''),
  last_triggered_at: ago(60 * 22),
  last_execution_id: null,
  last_execution_state: null,
  runtime_params: { region: 'eu' },
  upcoming_runs: [0, 1, 2].map((d) => new Date(Date.now() + 3_600_000 + d * 86_400_000).toISOString().replace('Z', '')),
}

/** A scheduled run (`/dlq/jobs` row), pending unless `over` says otherwise. */
export function dlqRow(over: Partial<A.DLQJobResponse> = {}): A.DLQJobResponse {
  return {
    id: 1,
    job_payload: {},
    pipeline_name: 'orders_sync',
    delay_minutes: 10,
    scheduled_at: ago(-10),
    status: 'pending',
    retry_count: 0,
    max_retries: 3,
    rate_limit: null,
    record_rate_limit: null,
    reason: null,
    error_message: null,
    created_at: ago(0),
    updated_at: null,
    processed_at: null,
    execution_id: null,
    warnings: null,
    ...over,
  }
}

/** A job row (`/executions/{id}/jobs`), completed unless `over` says otherwise. */
export function jobRow(over: Partial<A.JobRow> = {}): A.JobRow {
  return {
    job_id: 'j-0001',
    execution_id: 'e-run-0001',
    job_payload: {},
    state: 'completed',
    batch_number: 0,
    attempts: 1,
    next_attempt_at: null,
    processed_records: 0,
    error_message: null,
    error_traceback: null,
    stats: {},
    created_at: ago(4),
    updated_at: ago(3),
    dispatched_at: ago(4),
    completed_at: ago(3),
    ...over,
  }
}

/** A run moved to the archive after its last failed try (`/archive/jobs` row). */
export function archivedRow(over: Partial<A.ArchivedRun> = {}): A.ArchivedRun {
  return {
    id: 1,
    job_payload: {},
    pipeline_name: 'orders_sync',
    delay_minutes: 10,
    retry_count: 3,
    max_retries: 3,
    rate_limit: null,
    record_rate_limit: null,
    reason: null,
    error_message: null,
    created_at: ago(60),
    archived_at: ago(30),
    ...over,
  }
}

/** A row of either list: with `compact=true` its pushed records are their number. */
function listed<T extends { job_payload: Record<string, unknown> }>(row: T, c: Call): T {
  const { records } = row.job_payload
  return c.query.compact === 'true' && Array.isArray(records) ? { ...row, job_payload: { ...row.job_payload, records: { count: records.length } } } : row
}

/** One error group (`/executions/{id}/errors?group=error_type`, `/stats/errors`). */
export function errorGroup(over: Partial<A.ErrorGroup> = {}): A.ErrorGroup {
  return {
    error_type: 'DestinationError',
    count: 1,
    executions: 1,
    pipelines: ['orders_sync'],
    first_failed_at: ago(21),
    last_failed_at: ago(20),
    sample_job_id: 'j-f1',
    sample_execution_id: 'e-done-0002',
    sample_error_message: 'DestinationError: HTTP 503 Service Unavailable',
    ...over,
  }
}

/** A pull pipeline as `GET /pipelines` lists it, nothing declared unless `over` says. */
export function listedPipeline(over: Partial<A.ListedPipeline> = {}): A.ListedPipeline {
  const name = over.name ?? 'plain'
  return {
    name,
    parameters: [],
    computes_rate_limit: false,
    computes_record_rate_limit: false,
    has_end_hook: false,
    end_hooks: [],
    enable_duplicate_records: true,
    schedules: [],
    is_scheduled: false,
    kind: 'pull',
    folder: '',
    run_path: `/pipelines/${name}/run`,
    runtime_parameters: [],
    ...over,
  }
}

/** What `/analytics/*` answers: the status, and each pipeline's history by its name. */
export interface History {
  status: A.AnalyticsStatus
  overview: A.AnalyticsOverview
  pipelines: A.PipelineHistory[]
  errors: Record<string, A.ErrorTypeHistory[]>
  steps: Record<string, A.StepHistory[]>
  skips: Record<string, { records: A.SkipReason[]; jobs: A.SkipReason[] }>
  /** Points by metric (`jobs`, `failures`), for any pipeline. */
  points: Record<string, A.Point[]>
  /** Runs only the history holds (purged from Postgres), with their job attempts. */
  runs: Record<string, { detail: A.HistoryExecutionDetail; jobs: A.HistoryJob[] }>
  /** What `/analytics/executions/{id}/lineage` answers: the runs started from it. */
  lineage: Record<string, A.LineageNode[]>
  /** What `/analytics/jobs/{id}` answers: a job's finished attempts, newest first. */
  attempts: Record<string, A.HistoryJobAttempt[]>
  /** What `/analytics/jobs/{id}/trace` answers, by job and by trace id. */
  traces: Record<string, A.JobTrace>
  /** What `/analytics/system` answers. */
  system: A.SystemUsage
}

const NO_TELEMETRY = { available: false, reason: 'telemetry is off' }

/** A span of a trace, `parent` the id of the one it is under. */
export function span(id: string, parent: string | null, name: string, offset_ms: number, duration_ms: number, over: Partial<A.TraceSpan> = {}): A.TraceSpan {
  return { span_id: id, parent_span_id: parent, name, service: 'worker', started_at: `${ago(3)}Z`, offset_ms, duration_ms, failed: false, attributes: {}, events: [], ...over }
}

/** One process of `/analytics/system`. */
export function processUsage(instance: string, over: Partial<A.ProcessUsage> = {}): A.ProcessUsage {
  const points = (...values: (number | null)[]) => values.map((value, i) => ({ at: `${ago(values.length - i)}Z`, value }))
  return {
    service: 'worker',
    instance,
    last_seen_at: `${ago(0)}Z`,
    logs_dropped: 0,
    cpu_cores: points(0.5, 0.25),
    memory_bytes: points(100 * 1024 * 1024, 256 * 1024 * 1024),
    ...over,
  }
}

export function historyJob(over: Partial<A.HistoryJob> = {}): A.HistoryJob {
  return {
    job_id: 'j-hist-1',
    execution_id: 'e-hist-1',
    pipeline_name: 'orders_sync',
    outcome: 'completed',
    error_type: null,
    error_message: null,
    attempts: 1,
    retry_count: 0,
    records_input: 50,
    records_output: 50,
    records_skipped: 0,
    records_deduplicated: 0,
    destination_type: 'KafkaDestination',
    duration_ms: 420,
    skip_reason: null,
    created_at: `${ago(60 * 24 * 3)}Z`,
    completed_at: `${ago(60 * 24 * 3 - 1)}Z`,
    ...over,
  }
}

/** One attempt of `/analytics/jobs/{id}`: the job's row, with its steps and errors. */
export function historyAttempt(over: Partial<A.HistoryJobAttempt> = {}): A.HistoryJobAttempt {
  return {
    ...(historyJob() as A.HistoryJobAttempt),
    error_traceback: null,
    error_history: [],
    step_retries: {},
    started_pipelines: {},
    trace_id: null,
    trace_kept: false,
    steps: [],
    ...over,
  }
}

/** A run of three days ago as the history keeps it: 30 finished attempts, one failed. */
export function purgedRun(id = 'e-hist-1'): History['runs'][string] {
  const jobs = Array.from({ length: 30 }, (_, i) =>
    historyJob({
      job_id: `j-hist-${String(i).padStart(2, '0')}`,
      execution_id: id,
      ...(i === 0 ? { outcome: 'failed', error_type: 'DestinationError', error_message: 'HTTP 503 Service Unavailable', records_output: 0, retry_count: 1 } : {}),
    }),
  )
  return {
    jobs,
    detail: {
      execution: {
        execution_id: id,
        pipeline_name: 'orders_sync',
        state: 'failed',
        source: 'history',
        triggered_by: 'schedule',
        mode: 'distributed',
        depth: 0,
        total_jobs: 30,
        jobs_completed: 29,
        jobs_failed: 1,
        records_in: 1500,
        records_out: 1450,
        records_skipped: 7,
        error_message: '1 of 30 jobs failed',
        created_at: `${ago(60 * 24 * 3)}Z`,
        started_at: `${ago(60 * 24 * 3)}Z`,
        completed_at: `${ago(60 * 24 * 3 - 2)}Z`,
      },
      jobs_by_outcome: { completed: 29, failed: 1 },
      failures: 2,
      durations: { min_ms: 100, p50_ms: 420, p90_ms: 800, p99_ms: 1500, max_ms: 2000 },
      slowest_jobs: [{ job_id: 'j-hist-07', outcome: 'completed', duration_ms: 2000, records_output: 50, completed_at: `${ago(60 * 24 * 3 - 1)}Z` }],
    },
  }
}

export function historyStatus(over: Partial<A.AnalyticsStatus> = {}): A.AnalyticsStatus {
  const stream = (name: string, lag_seconds: number, pending_rows: number): A.StreamStatus => ({
    stream: name,
    synced_until: ago(1),
    last_copied_at: ago(1),
    lag_seconds,
    pending_rows,
  })
  return {
    enabled: true,
    database: 'reflowfy',
    retention_days: 30,
    max_range_days: 30,
    telemetry: false,
    sync_owner: 'manager-0',
    sync_heartbeat_at: ago(0),
    last_error_type: null,
    last_error_stream: null,
    last_error_at: null,
    streams: [stream('executions', 0, 0), stream('jobs', 4, 12), stream('pipeline_starts', 0, 0)],
    ...over,
  }
}

export function errorHistory(over: Partial<A.ErrorTypeHistory> = {}): A.ErrorTypeHistory {
  return {
    error_type: 'DestinationError',
    failures: 9,
    failed_jobs: 4,
    runs: 2,
    first_seen: ago(60 * 24 * 5),
    last_seen: ago(30),
    sample_message: 'DestinationError: HTTP 503 Service Unavailable',
    sample_job_id: 'j-hist-1',
    sample_execution_id: 'e-hist-1',
    over_time: [],
    ...over,
  }
}

export function pipelineHistory(pipeline: string, over: Partial<A.PipelineHistory> = {}): A.PipelineHistory {
  return {
    pipeline,
    runs: 3,
    runs_by_state: { completed: 2, failed: 1 },
    success_rate: 0.6667,
    records_in: 100,
    records_out: 90,
    jobs: 12,
    job_p50_ms: 20,
    job_p95_ms: 90,
    failures: 0,
    last_run_at: ago(30),
    last_state: 'failed',
    daily_jobs: [],
    ...over,
  }
}

/** What the server adds up across pipelines: a type once, with its newest failure's sample. */
function errorsAcross(h: History, parts: number): A.ErrorTypeAcross[] {
  const types = new Map<string, A.ErrorTypeAcross>()
  for (const [pipeline, errors] of Object.entries(h.errors))
    for (const e of errors) {
      const seen = types.get(e.error_type)
      const newest = seen && seen.last_seen > e.last_seen ? seen : e
      types.set(e.error_type, {
        ...newest,
        failures: e.failures + (seen?.failures ?? 0),
        failed_jobs: e.failed_jobs + (seen?.failed_jobs ?? 0),
        runs: e.runs + (seen?.runs ?? 0),
        first_seen: seen && seen.first_seen < e.first_seen ? seen.first_seen : e.first_seen,
        pipelines: [...(seen?.pipelines ?? []), pipeline],
        over_time: [...Array<number>(parts - 1).fill(0), e.failures + (seen?.failures ?? 0)],
      })
    }
  return [...types.values()]
}

/** A deployment with analytics on: history for the seeded pipelines. */
export function history(over: Partial<History> = {}): History {
  return {
    status: historyStatus(),
    overview: { window: { start: ago(24 * 60), end: ago(0) }, jobs: 0, jobs_by_outcome: {}, records_out: 0, failures: 0, success_rate: null, top_failing: [], hourly: [] },
    pipelines: [pipelineHistory('orders_sync'), pipelineHistory('enrich_users', { jobs: 3 }), pipelineHistory('idle', { jobs: 0 })],
    errors: {
      orders_sync: [errorHistory()],
      enrich_users: [
        errorHistory({ failures: 2, failed_jobs: 2, runs: 1, last_seen: ago(5), sample_job_id: 'j-hist-2', sample_execution_id: 'e-hist-2' }),
        errorHistory({ error_type: 'KeyError', failures: 1, failed_jobs: 1, runs: 1, sample_message: "KeyError: 'id'" }),
      ],
    },
    steps: {
      orders_sync: [
        { step: 'stamp', mode: 'per_record', runs: 12, p50_ms: 40, p95_ms: 900, p99_ms: 1200, records_in: 400, records_out: 396, records_skipped: 4, skip_rate: 0.01 },
        { step: 'add_tax', mode: 'sync', runs: 12, p50_ms: 3, p95_ms: 12, p99_ms: 20, records_in: 400, records_out: 400, records_skipped: 0, skip_rate: 0 },
      ],
    },
    skips: { orders_sync: { records: [{ step: 'stamp', reason: 'test tenant', count: 4, last_seen: ago(5) }], jobs: [] } },
    points: {},
    runs: {},
    lineage: {},
    attempts: {},
    traces: {},
    system: NO_TELEMETRY,
    ...over,
  }
}

/** One open `GET /events`, as the test drives it. */
export interface Stream {
  execution: string | null
  /** The id of the last rows of the stream before it, when it is to go on from there. */
  after: string | null
  /** Whether the console still reads it. */
  open: boolean
  /** Raw bytes, cut wherever the test likes. */
  raw(text: string): void
  send(name: string, data: unknown, id?: string): void
  end(): void
}

export interface FakeApi {
  calls: Call[]
  db: {
    config: A.ApiConfig | null
    pipelines: A.ListedPipeline[]
    /** What of the project did not load. */
    problems: string[]
    /** What `POST /dlq/schedule` warns of. */
    warnings: string[] | null
    schedules: A.ScheduleRow[]
    executions: A.ExecutionRow[]
    /** What each run's jobs set aside (`on_error="keep"`), by execution id. */
    failedRecords: Record<string, A.FailedRecord[]>
    /** How many of them one retry takes. */
    retriedAtOnce: number
    /** Runs Postgres has purged: only the history lists them. */
    purged: A.ExecutionRow[]
    stats: Map<string, A.ExecutionStats>
    jobs: Map<string, A.JobRow[]>
    /** `/executions/{id}/errors?group=error_type` rows. */
    errors: Map<string, A.ErrorGroup[]>
    dlq: A.DLQJobResponse[]
    archive: A.ArchivedRun[]
    /** `/stats/errors` groups; null: 404, as a manager from before the route. */
    day: { groups: A.ErrorGroup[] } | null
    /** `/stats/timeline`, nothing counted unless a test says so; null: 404, as a manager from before
     * the route. */
    timeline: A.JobsTimeline | null
    /** `/system/health`; null: 404, as a manager from before the route. */
    health: A.SystemHealth | null
    /** `/analytics/*`; null: 404, as a deployment with analytics off. */
    history: History | null
    /** The Elasticsearch sources Archaeologist offers; null: a manager without it. */
    searchable: A.SearchableSource[] | null
  }
  /** Answer `method path` (a regex on the path) with this status and body instead, until the
   * function it returns is called. */
  fail(method: string, route: RegExp, status: number, body?: unknown): () => void
  /** `GET /events`: null, a 404, as an API from before the route; `[]`, served, and each open
   * stream is in it. */
  streams: Stream[] | null
  /** How far the server's clock is ahead of the browser's, in ms (every answer has a `Date`). */
  ahead: number
  /** The requests made to a route, method and path regex. */
  sent(method: string, route: RegExp): Call[]
  token: string | null
  /** Answer one request, as `fetch` would. */
  answer(input: string | URL | Request, init?: RequestInit): Promise<Response>
}

/** A deployment in memory. `token`: the API wants this bearer token (else no auth). */
const created = (e: A.ExecutionRow) => Date.parse(`${String(e.created_at)}Z`)
const ended = (e: A.ExecutionRow) => (e.completed_at ? Date.parse(`${e.completed_at}Z`) : null)
/** What a list of runs is filtered by, and what a run has of each. */
const RUN_FACETS = {
  pipelines: { asked: (c: Call) => c.pipelines, of: (e: A.ExecutionRow) => [String(e.pipeline_name)] },
  states: { asked: (c: Call) => several(c.query.state), of: (e: A.ExecutionRow) => [String(e.state)] },
  triggers: { asked: (c: Call) => several(c.query.triggered_by), of: (e: A.ExecutionRow) => (e.triggered_by ? [String(e.triggered_by)] : []) },
  jobs: {
    asked: (c: Call) => several(c.query.jobs),
    of: (e: A.ExecutionRow) => [...(Number(e.jobs_failed) > 0 ? ['failed'] : []), e.state === 'completed' && e.total_jobs === 0 ? 'none' : 'some'],
  },
}
type Facet = keyof typeof RUN_FACETS
const several = (value: string | undefined) => (value ?? '').split(',').filter(Boolean)

/** The runs that pass every filter of the request but one, as both lists of the manager read them. */
function passingRuns(runs: A.ExecutionRow[], { query: q, ...c }: Call, but?: Facet): A.ExecutionRow[] {
  const from = q.since ?? q.from
  const to = q.until ?? q.to
  return runs.filter((e) => {
    const end = ended(e)
    return (
      (Object.keys(RUN_FACETS) as Facet[]).every((name) => {
        const asked = RUN_FACETS[name].asked({ query: q, ...c })
        return name === but || asked.length === 0 || RUN_FACETS[name].of(e).some((x) => asked.includes(x))
      }) &&
      (!q.id || [String(e.execution_id), String(e.execution_id).slice(-8)].some((x) => x.toLowerCase().startsWith(q.id.toLowerCase()))) &&
      (!from || created(e) >= Date.parse(from)) &&
      (!to || created(e) <= Date.parse(to)) &&
      (!q.active_since || end === null || end >= Date.parse(q.active_since))
    )
  })
}

/** In the order asked for, newest first when none is; ties by id in the same direction. */
function listRuns(runs: A.ExecutionRow[], c: Call): A.ExecutionRow[] {
  const value = (e: A.ExecutionRow): string | number =>
    c.query.sort === 'pipeline'
      ? String(e.pipeline_name)
      : c.query.sort === 'jobs'
        ? Number(e.total_jobs ?? 0)
        : c.query.sort === 'records_out'
          ? Number(e.records_out ?? 0)
          : c.query.sort === 'duration'
            ? (ended(e) ?? Date.now()) - (e.started_at ? Date.parse(`${String(e.started_at)}Z`) : created(e)) - (e.idle_periods ?? []).reduce((ms, p) => ms + Date.parse(p.reopened_at) - Date.parse(p.ended_at), 0)
            : created(e)
  const compare = (a: string | number, b: string | number) => (a < b ? -1 : a > b ? 1 : 0)
  const way = c.query.order === 'asc' ? 1 : -1
  return passingRuns(runs, c).sort((a, b) => way * (compare(value(a), value(b)) || compare(String(a.execution_id), String(b.execution_id))))
}

function countRuns(runs: A.ExecutionRow[], c: Call): A.RunCounts {
  const count = (name: Facet) => {
    const found: Record<string, number> = {}
    for (const e of passingRuns(runs, c, name)) for (const value of RUN_FACETS[name].of(e)) found[value] = (found[value] ?? 0) + 1
    return found
  }
  return { total: passingRuns(runs, c).length, pipelines: count('pipelines'), states: count('states'), triggers: count('triggers'), jobs: { failed: 0, none: 0, ...count('jobs') } }
}

/** The type of a job's error; '' for a failed one stored without. */
const errorTypeOf = (j: A.JobRow) => j.stats?.error_type ?? (j.state === 'failed' ? '' : null)

/** The jobs that pass every filter of the request but one, as the manager reads them. */
function passingJobs(jobs: A.JobRow[], c: Call, but?: 'state' | 'error'): A.JobRow[] {
  const states = several(c.query.state)
  const text = (c.query.job ?? '').toLowerCase()
  return jobs.filter((j) => {
    const type = errorTypeOf(j)
    return (
      (but === 'state' || states.length === 0 || states.includes(j.state)) &&
      (but === 'error' || c.errorTypes.length === 0 || (type !== null && c.errorTypes.includes(type))) &&
      (!text || j.job_id.toLowerCase().startsWith(text) || String(j.batch_number) === text)
    )
  })
}

/** In the order asked for, as they were made when none is; jobs without the value come last. */
function listJobs(jobs: A.JobRow[], c: Call): A.JobRow[] {
  const rows = passingJobs(jobs, c)
  const way = c.query.order === 'desc' ? -1 : 1
  if ((c.query.sort ?? 'created_at') === 'created_at') return way === 1 ? rows : rows.reverse()
  const value = (j: A.JobRow) => (c.query.sort === 'records' ? j.stats?.records_input : j.stats?.duration_seconds) || null
  return rows.sort((a, b) => {
    const [x, y] = [value(a), value(b)]
    return x === null || y === null ? Number(x === null) - Number(y === null) : way * (x - y)
  })
}

function countJobs(jobs: A.JobRow[], c: Call): A.JobCounts {
  const count = (rows: A.JobRow[], of: (j: A.JobRow) => string | null) => {
    const found: Record<string, number> = {}
    for (const value of rows.map(of)) if (value !== null) found[value] = (found[value] ?? 0) + 1
    return found
  }
  return { total: passingJobs(jobs, c).length, states: count(passingJobs(jobs, c, 'state'), (j) => j.state), error_types: count(passingJobs(jobs, c, 'error'), errorTypeOf) }
}

const NO_JOBS = { completed: 0, failed: 0, deduplicated: 0, records_out: 0 }

export function deployment(opts: { token?: string | null; seed?: boolean } = {}): FakeApi {
  const seed = opts.seed ?? true
  const failures: { method: string; route: RegExp; status: number; body: unknown }[] = []
  const api: FakeApi = {
    streams: null,
    ahead: 0,
    calls: [],
    token: opts.token ?? null,
    db: {
      config: { version: '9.9.9', auth: Boolean(opts.token), kibana_url: null },
      pipelines: seed ? [structuredClone(PIPELINE), structuredClone(PUSH_PIPELINE)] : [],
      problems: [],
      warnings: null,
      schedules: seed ? [structuredClone(SCHEDULE)] : [],
      executions: seed
        ? [
            execution(),
            execution({
              execution_id: 'e-done-0002',
              state: 'failed',
              total_jobs: 4,
              jobs_dispatched: 4,
              jobs_completed: 2,
              jobs_failed: 2,
              created_at: ago(30),
              completed_at: ago(20),
              error_message: '2 of 4 jobs failed; see /executions/e-done-0002/errors',
              mode: 'local',
            }),
            execution({
              execution_id: 'e-old-0003',
              pipeline_name: 'enrich_users',
              state: 'completed',
              total_jobs: 1,
              jobs_dispatched: 1,
              jobs_completed: 1,
              created_at: ago(90),
              completed_at: ago(89),
              mode: null,
              records_in: null,
              records_out: null,
              records_skipped: null,
              records_deduplicated: null,
            }),
          ]
        : [],
      stats: new Map(),
      jobs: new Map(),
      errors: new Map(
        seed
          ? [
              [
                'e-done-0002',
                [errorGroup({ count: 2 })],
              ],
            ]
          : [],
      ),
      dlq: seed
        ? [
            dlqRow({ id: 7, scheduled_at: new Date(Date.now() + 600_000).toISOString().replace('Z', ''), created_at: ago(3), job_payload: { region: 'us' } }),
          ]
        : [],
      archive: [],
      day: { groups: [] },
      timeline: {
        since: ago(360),
        until: ago(0),
        step_seconds: 60,
        total: NO_JOBS,
        before: NO_JOBS,
        buckets: [],
        pipelines: [],
      },
      health: null,
      history: null,
      searchable: null,
      failedRecords: {},
      retriedAtOnce: 1000,
      purged: [],
    },
    fail(method, route, status, body) {
      const failure = { method, route, status, body: body ?? { detail: `HTTP ${status}` } }
      failures.push(failure)
      return () => void failures.splice(failures.indexOf(failure), 1)
    },
    sent(method, route) {
      return api.calls.filter((c) => c.method === method && route.test(c.path))
    },
    answer,
  }

  const json = (status: number, body: unknown) =>
    // A BigInt is written as the whole number it is, as Python writes any.
    new Response(body === undefined ? '' : stringify(body), { status, headers: { 'content-type': 'application/json', date: new Date(Date.now() + api.ahead).toUTCString() } })
  /** A success: the body is what the route's contract says it answers. */
  const ok = <R extends keyof A.Answers>(_route: R, body: A.Answers[R], status = 200) => json(status, body)

  function stream(streams: Stream[], c: Call, signal?: AbortSignal | null): Response {
    const bytes = new TextEncoder()
    const body = new ReadableStream<Uint8Array>({
      start(to) {
        const one: Stream = {
          execution: c.query.execution ?? null,
          after: c.query.after ?? null,
          open: true,
          raw: (text) => to.enqueue(bytes.encode(text)),
          send: (name, data, id) => one.raw(`event: ${name}\n${id ? `id: ${id}\n` : ''}data: ${JSON.stringify(data)}\n\n`),
          end: () => {
            one.open = false
            to.close()
          },
        }
        signal?.addEventListener('abort', () => {
          if (one.open) to.error(new DOMException('aborted', 'AbortError'))
          one.open = false
        })
        streams.push(one)
        one.raw(': open\n\n')
      },
    })
    return new Response(body, { status: 200, headers: { 'content-type': 'text/event-stream' } })
  }

  function route(c: Call): Response {
    for (const f of failures) if (f.method === c.method && f.route.test(c.path)) return json(f.status, f.body)
    if (api.token && c.auth !== `Bearer ${api.token}`) return json(401, { detail: 'Not authenticated' })
    const { db } = api
    const m = (re: RegExp) => re.exec(c.path)
    let hit: RegExpExecArray | null
    if (c.method === 'GET' && c.path === '/config') return db.config ? ok('GET /config', db.config) : json(404, { detail: 'Not Found' })
    if (c.method === 'GET' && c.path === '/pipelines') return ok('GET /pipelines', { pipelines: db.pipelines, problems: db.problems })
    if (c.method === 'GET' && c.path === '/schedules') return ok('GET /schedules', { schedules: db.schedules, total: db.schedules.length })
    if (c.method === 'GET' && c.path === '/executions/counts') return ok('GET /executions/counts', countRuns(db.executions, c))
    if (c.method === 'GET' && c.path === '/executions/page') {
      // As the manager answers: every filter, in the order asked for; the cursor says how far.
      // It goes on from there also when that run no longer passes the filters.
      const every = listRuns(db.executions, { ...c, query: { sort: c.query.sort, order: c.query.order }, pipelines: [] })
      const place = (id: string) => every.findIndex((e) => e.execution_id === id)
      const from = c.query.cursor ? place(c.query.cursor) : -1
      if (c.query.cursor && from < 0) return json(422, { detail: 'cursor is not one an answer gave' })
      const rows = listRuns(db.executions, c)
      const start = rows.filter((e) => place(e.execution_id) <= from).length
      const items = rows.slice(start, start + Number(c.query.limit ?? 50)).map(({ runtime_params: _, ...row }) => row)
      return ok('GET /executions/page', { items, next_cursor: start + items.length < rows.length ? items[items.length - 1].execution_id : null })
    }
    if (c.method === 'GET' && c.path === '/executions') {
      // As the manager answers: every filter, newest first, then the rows after
      // `before` (422 for an id it does not list).
      const rows = listRuns(db.executions, c).filter((e, i, all) => c.query.latest !== 'true' || all.findIndex((x) => x.pipeline_name === e.pipeline_name) === i)
      let from = 0
      if (c.query.before) {
        from = rows.findIndex((e) => e.execution_id === c.query.before) + 1
        if (from === 0) return json(422, { detail: `before: no execution ${c.query.before}` })
      }
      // A list row has no runtime_params (Execution.summary_dict).
      return ok('GET /executions', rows.slice(from, from + Number(c.query.limit ?? 50)).map(({ runtime_params: _, ...row }) => row))
    }
    if (c.method === 'GET' && (hit = m(/^\/executions\/([^/]+)\/stats$/))) {
      const e = db.executions.find((x) => x.execution_id === decodeURIComponent(hit![1]))
      if (!e) return json(404, { detail: 'Execution not found' })
      return ok('GET /executions/{execution_id}/stats', db.stats.get(e.execution_id) ?? stats(e))
    }
    if (c.method === 'GET' && (hit = m(/^\/executions\/([^/]+)\/jobs\/counts$/)))
      return ok('GET /executions/{execution_id}/jobs/counts', countJobs(db.jobs.get(decodeURIComponent(hit[1])) ?? [], c))
    if (c.method === 'GET' && (hit = m(/^\/executions\/([^/]+)\/jobs\/([^/]+)$/))) {
      const row = (db.jobs.get(decodeURIComponent(hit[1])) ?? []).find((j) => j.job_id === decodeURIComponent(hit![2]))
      return row
        ? ok('GET /executions/{execution_id}/jobs/{job_id}', row)
        : json(404, { detail: `Execution '${hit[1]}' has no job '${hit[2]}'` })
    }
    if (c.method === 'GET' && (hit = m(/^\/executions\/([^/]+)\/jobs$/))) {
      const id = decodeURIComponent(hit[1])
      const all = db.jobs.get(id) ?? []
      const rows = listJobs(all, c)
      const offset = Number(c.query.offset ?? 0)
      return ok('GET /executions/{execution_id}/jobs', rows.slice(offset, offset + Number(c.query.limit ?? 50)))
    }
    if (c.method === 'GET' && (hit = m(/^\/executions\/([^/]+)\/errors$/))) {
      const id = decodeURIComponent(hit[1])
      const groups = db.errors.get(id) ?? (db.purged.some((e) => e.execution_id === id) ? null : [])
      return groups ? ok('GET /executions/{execution_id}/errors', groups) : json(404, { detail: `Execution ${id} not found` })
    }
    if (c.method === 'GET' && c.path.startsWith('/analytics/')) {
      const h = db.history
      if (!h) return json(404, { detail: 'Analytics is not enabled. Set ANALYTICS_ENABLED=true and CLICKHOUSE_URL.' })
      const window = { start: c.query.from ?? ago(24 * 60), end: ago(0) }
      if (c.path === '/analytics/status') return ok('GET /analytics/status', h.status)
      const end = c.query.to ? Date.parse(c.query.to) : Date.now() + api.ahead
      if (c.query.from && end - Date.parse(c.query.from) > h.status.max_range_days * 86_400_000)
        return json(422, { detail: `the range is at most ${h.status.max_range_days} days (the history kept)` })
      if (c.path === '/analytics/overview') return ok('GET /analytics/overview', { ...h.overview, window })
      if (c.path === '/analytics/errors') return ok('GET /analytics/errors', { window, errors: errorsAcross(h, Number(c.query.parts ?? 24)) })
      if (c.path === '/analytics/pipelines') return ok('GET /analytics/pipelines', { window, pipelines: h.pipelines })
      if ((hit = m(/^\/analytics\/pipelines\/([^/]+)\/(errors|steps|skip-reasons|timeseries)$/))) {
        const pipeline = decodeURIComponent(hit[1])
        if (hit[2] === 'errors') {
          const parts = Number(c.query.parts ?? 24)
          const errors = (h.errors[pipeline] ?? []).map((e) => ({ ...e, over_time: [...Array<number>(parts - 1).fill(0), e.failures] }))
          return ok('GET /analytics/pipelines/{pipeline_name}/errors', { window, pipeline, errors })
        }
        if (hit[2] === 'steps') return ok('GET /analytics/pipelines/{pipeline_name}/steps', { window, pipeline, steps: h.steps[pipeline] ?? [] })
        if (hit[2] === 'skip-reasons') return ok('GET /analytics/pipelines/{pipeline_name}/skip-reasons', { window, pipeline, ...(h.skips[pipeline] ?? { records: [], jobs: [] }) })
        return ok('GET /analytics/pipelines/{pipeline_name}/timeseries', {
          window,
          pipeline,
          metric: c.query.metric,
          interval: c.query.interval,
          points: h.points[c.query.metric] ?? [],
        })
      }
      if ((hit = m(/^\/analytics\/jobs\/([^/]+)\/trace$/))) {
        const trace = h.traces[c.query.trace_id ?? decodeURIComponent(hit[1])]
        return trace ? ok('GET /analytics/jobs/{job_id}/trace', trace) : json(404, { detail: 'Job not found' })
      }
      if ((hit = m(/^\/analytics\/jobs\/([^/]+)$/))) {
        const job_id = decodeURIComponent(hit[1])
        const attempts = h.attempts[job_id]
        return attempts ? ok('GET /analytics/jobs/{job_id}', { job_id, attempts }) : json(404, { detail: 'Job not in the history' })
      }
      if (c.path === '/analytics/system') return ok('GET /analytics/system', h.system)
      if (c.path === '/analytics/executions/counts') return ok('GET /analytics/executions/counts', countRuns([...db.executions, ...db.purged], c))
      if ((hit = m(/^\/analytics\/executions\/([^/]+)\/lineage$/))) {
        const execution_id = decodeURIComponent(hit[1])
        return ok('GET /analytics/executions/{execution_id}/lineage', { execution_id, children: h.lineage[execution_id] ?? [], truncated: false })
      }
      if ((hit = m(/^\/analytics\/executions\/([^/]+)(\/jobs)?$/))) {
        const id = decodeURIComponent(hit[1])
        const run = h.runs[id]
        if (!run) return json(404, { detail: `No execution ${id} in the history` })
        if (!hit[2]) return ok('GET /analytics/executions/{execution_id}', run.detail)
        const rows = run.jobs.filter((j) => !c.query.outcome || j.outcome === c.query.outcome)
        const start = c.query.cursor ? Number(c.query.cursor.replace('at-', '')) : 0
        const end = start + Number(c.query.limit ?? 50)
        return ok('GET /analytics/executions/{execution_id}/jobs', {
          execution_id: id,
          jobs: rows.slice(start, end),
          next_cursor: end < rows.length ? `at-${end}` : null,
        })
      }
      if (c.path === '/analytics/executions') {
        // The merged list: the same runs, newest first; the cursor is the position to go on from.
        const rows = listRuns([...db.executions, ...db.purged], c)
        const start = c.query.cursor ? Number(c.query.cursor.replace('at-', '')) : 0
        if (Number.isNaN(start)) return json(422, { detail: 'cursor: not one this API gave' })
        const end = start + Number(c.query.limit ?? 50)
        return ok('GET /analytics/executions', {
          window,
          executions: rows.slice(start, end).map((e) => ({
            ...e,
            source: e.completed_at ? ('history' as const) : ('live' as const),
            created_at: `${String(e.created_at)}Z`,
            completed_at: e.completed_at ? `${e.completed_at}Z` : null,
          })),
          next_cursor: end < rows.length ? `at-${end}` : null,
        })
      }
      return json(404, { detail: 'Not Found' })
    }
    if (c.method === 'GET' && c.path === '/system/health') return db.health ? ok('GET /system/health', db.health) : json(404, { detail: 'Not Found' })
    if (c.method === 'GET' && c.path === '/stats/timeline') return db.timeline ? ok('GET /stats/timeline', db.timeline) : json(404, { detail: 'Not Found' })
    if (c.method === 'GET' && c.path === '/stats/errors' && c.query.parts && Date.parse(c.query.since) >= Date.now()) return json(422, { detail: 'since must be before until and now' })
    if (c.method === 'GET' && c.path === '/stats/errors')
      return db.day
        ? ok('GET /stats/errors', { since: c.query.since, total_failed_jobs: db.day.groups.reduce((n, g) => n + g.count, 0), groups: db.day.groups })
        : json(404, { detail: 'Not Found' })
    if (c.method === 'GET' && (hit = m(/^\/executions\/([^/]+)\/failed-records$/)))
      return ok('GET /executions/{execution_id}/failed-records', (db.failedRecords[decodeURIComponent(hit[1])] ?? []).slice(0, Number(c.query.limit)))
    if (c.method === 'POST' && (hit = m(/^\/executions\/([^/]+)\/retry-failed-records$/))) {
      const e = db.executions.find((x) => x.execution_id === decodeURIComponent(hit![1]))
      if (!e) return json(404, { detail: 'Execution not found' })
      if (e.state === 'paused') return json(409, { detail: 'Execution is paused: resume it first' })
      // As the manager does: so many at once, each now in a job of its own.
      const waiting = (db.failedRecords[e.execution_id] ?? []).filter((r) => r.retry_job_id === null)
      const taken = waiting.slice(0, db.retriedAtOnce)
      for (const r of taken) Object.assign(r, { retry_job_id: `j-again-${r.position}`, retry_state: 'pending' })
      if (taken.length > 0) Object.assign(e, { state: 'running', completed_at: null, records_failed: waiting.length - taken.length })
      return ok('POST /executions/{execution_id}/retry-failed-records', { execution_id: e.execution_id, requeued: taken.length, left: waiting.length - taken.length })
    }
    if (c.method === 'POST' && (hit = m(/^\/executions\/([^/]+)\/(cancel|pause|resume|retry-failed)$/))) {
      const e = db.executions.find((x) => x.execution_id === decodeURIComponent(hit![1]))
      if (!e) return json(404, { detail: 'Execution not found' })
      const action = hit[2]
      if (action === 'cancel') {
        if (['completed', 'failed', 'cancelled'].includes(String(e.state))) return json(409, { detail: `Execution is already ${String(e.state)}` })
        e.state = 'cancelled'
        e.completed_at = ago(0)
        return ok('POST /executions/{execution_id}/cancel', { message: 'Execution cancelled', execution: e, cancelled_jobs: 3 })
      }
      if (action === 'pause') {
        e.state = 'paused'
        return ok('POST /executions/{execution_id}/pause', { message: 'Execution paused', execution: e })
      }
      if (action === 'resume') {
        e.state = 'running'
        return ok('POST /executions/{execution_id}/resume', { message: 'Execution resumed', execution: e })
      }
      const requeued = e.jobs_failed
      e.state = 'running'
      e.jobs_failed = 0
      Object.assign(e, { completed_at: null, error_message: null, hooks_fired_at: null, hooks_finished_at: null, hook_error: null })
      return ok('POST /executions/{execution_id}/retry-failed', { execution_id: e.execution_id, requeued })
    }
    if (c.method === 'PATCH' && (hit = m(/^\/executions\/([^/]+)\/rate-limit$/))) {
      const e = db.executions.find((x) => x.execution_id === decodeURIComponent(hit![1]))
      if (!e) return json(404, { detail: 'Execution not found' })
      if (['completed', 'failed', 'cancelled'].includes(String(e.state))) return json(409, { detail: `Execution '${e.execution_id}' is already finished` })
      const b = c.body as A.ChangeRateLimits
      const changed = (['rate_limit', 'record_rate_limit'] as const).filter((k) => k in b)
      if (changed.length === 0) return json(422, { detail: 'Give rate_limit, record_rate_limit or both' })
      // As the manager does: a lifted limit is kept as 0.
      for (const k of changed) e[k] = b[k] ?? 0
      return ok('PATCH /executions/{execution_id}/rate-limit', { execution_id: e.execution_id, changed })
    }
    if (c.method === 'PATCH' && (hit = m(/^\/executions\/([^/]+)\/state$/))) {
      const e = db.executions.find((x) => x.execution_id === decodeURIComponent(hit![1]))
      if (!e) return json(404, { detail: 'Execution not found' })
      const b = c.body as { state: A.ExecutionRow['state']; error_message: string | null }
      e.state = b.state
      e.error_message = b.error_message
      e.completed_at = ago(0)
      return ok('PATCH /executions/{execution_id}/state', e)
    }
    if (c.method === 'POST' && (hit = m(/^\/pipelines\/(.+)\/run$/))) {
      const p = db.pipelines.find((x) => x.run_path === c.path)
      if (!p) return json(404, { detail: 'Not Found' })
      const id = `e-new-${String(db.executions.length).padStart(4, '0')}`
      db.executions.unshift(execution({ execution_id: id, pipeline_name: p.name, state: 'pending', total_jobs: 0, jobs_dispatched: 0, jobs_completed: 0, created_at: ago(0), mode: c.query.mode ?? null, reason: c.query.run_reason ?? null, plan_complete: false }))
      // The API's run routes answer 200 (routes.py), with the manager's status.
      const answer: A.PipelineRunResponse = { execution_id: id, pipeline_name: p.name, mode: c.query.mode ?? 'distributed', status: { state: 'pending' } }
      return json(200, answer)
    }
    if (c.method === 'POST' && (hit = m(/^\/schedules\/([^/]+)(?:\/([^/]+))?\/(pause|resume)$/))) {
      const [, p, s, action] = hit
      const rows = db.schedules.filter((x) => x.pipeline_name === decodeURIComponent(p) && (!s || x.schedule_name === decodeURIComponent(s)))
      if (!rows.length) return json(404, { detail: 'No such schedule' })
      const want = action === 'pause'
      const changed = rows.filter((x) => x.paused !== want)
      for (const x of changed) {
        x.paused = want
        x.paused_reason = want ? ((c.body as { reason?: string } | null)?.reason ?? null) : null
        x.paused_at = want ? ago(0) : null
      }
      return ok('POST /schedules/{pipeline_name}/pause', { pipeline_name: decodeURIComponent(p), changed: changed.map((x) => x.schedule_name), schedules: rows })
    }
    if (c.method === 'GET' && c.path === '/dlq/jobs') {
      const rows = db.dlq.filter((x) => !c.query.status_filter || x.status === c.query.status_filter).sort((a, b) => b.created_at.localeCompare(a.created_at))
      return ok('GET /dlq/jobs', { jobs: rows.slice(0, Number(c.query.limit ?? 100)).map((x) => listed(x, c)), total: rows.length })
    }
    if (c.method === 'GET' && c.path === '/archive/jobs') {
      const limit = Number(c.query.limit ?? 100)
      return ok('GET /archive/jobs', { jobs: db.archive.slice(0, limit).map((x) => listed(x, c)), total: db.archive.length, limit, offset: 0 })
    }
    if (c.method === 'GET' && (hit = m(/^\/(dlq|archive)\/jobs\/([^/]+)$/))) {
      const id = hit[2]
      const archived = db.archive.find((x) => String(x.id) === id)
      const queued = db.dlq.find((x) => String(x.id) === id)
      if (hit[1] === 'archive') return archived ? ok('GET /archive/jobs/{job_id}', archived) : json(404, { detail: `Archived job ${id} not found` })
      return queued ? ok('GET /dlq/jobs/{job_id}', queued) : json(404, { detail: `DLQ job ${id} not found` })
    }
    if (c.method === 'DELETE' && (hit = m(/^\/dlq\/jobs\/([^/]+)$/))) {
      const j = db.dlq.find((x) => String(x.id) === decodeURIComponent(hit![1]))
      if (!j || j.status !== 'pending') return json(400, { detail: 'Only a pending DLQ job can be cancelled' })
      j.status = 'cancelled'
      return ok('DELETE /dlq/jobs/{job_id}', { message: `DLQ job ${j.id} cancelled` })
    }
    if (c.method === 'POST' && (hit = m(/^\/dlq\/jobs\/([^/]+)\/dispatch$/))) {
      const j = db.dlq.find((x) => String(x.id) === decodeURIComponent(hit![1]))
      if (!j) return json(404, { detail: 'DLQ job not found' })
      if (j.status !== 'pending') return json(400, { detail: `Job ${j.id} is not pending (status: ${j.status})` })
      j.status = 'completed'
      j.execution_id = 'e-dlq-0009'
      db.executions.unshift(execution({ execution_id: 'e-dlq-0009', pipeline_name: j.pipeline_name, state: 'pending', created_at: ago(0) }))
      return ok('POST /dlq/jobs/{job_id}/dispatch', { dispatched_count: 1, execution_id: 'e-dlq-0009', execution_ids: ['e-dlq-0009'], message: 'Dispatched 1 job(s)' })
    }
    // A manager from before Archaeologist does not know these.
    if (c.path.startsWith('/archaeologist/') && db.searchable) {
      if (c.method === 'GET') return ok('GET /archaeologist/sources', { enabled: true, sources: db.searchable })
      if (c.path === '/archaeologist/search') {
        const { source, index, id_field, query } = c.body as RecordSearch
        const n = api.sent('POST', /search$/).length
        return ok('POST /archaeologist/search', { source, index, id_field, query, pit_id: `pit-${n}`, records: 2, digest: 'two', documents: 4, repeated: 1, without_id: 1, samples: ['A-1', 'A-2'], minutes: 30 })
      }
      const b = c.body as { pipeline_name: string }
      const id = `e-new-${String(db.executions.length).padStart(4, '0')}`
      db.executions.unshift(execution({ execution_id: id, pipeline_name: b.pipeline_name, state: 'pending', total_jobs: 0, jobs_dispatched: 0, jobs_completed: 0, created_at: ago(0), plan_complete: false }))
      return ok('POST /archaeologist/run', { execution_id: id, pipeline_name: b.pipeline_name, mode: 'local', state: 'pending', message: '', status_url: '' }, 202)
    }
    if (c.method === 'POST' && c.path === '/dlq/schedule') {
      const b = c.body as { pipeline_name: string; job_payload: Row; delay_minutes?: number; rate_limit?: number; record_rate_limit?: number; reason?: string }
      if (!db.pipelines.some((p) => p.name === b.pipeline_name)) return json(404, { detail: `Pipeline '${b.pipeline_name}' not found` })
      const row = dlqRow({ id: db.dlq.length + 100, pipeline_name: b.pipeline_name, delay_minutes: b.delay_minutes ?? 0, scheduled_at: ago(-(b.delay_minutes ?? 0)), job_payload: b.job_payload, rate_limit: b.rate_limit ?? null, record_rate_limit: b.record_rate_limit ?? null, reason: b.reason ?? null })
      db.dlq.push(row)
      return ok('POST /dlq/schedule', { ...row, warnings: db.warnings }, 201)
    }
    return json(404, { detail: 'Not Found' })
  }

  async function answer(input: string | URL | Request, init?: RequestInit): Promise<Response> {
    const u = new URL(String(input), 'http://console.test')
    const headers = new Headers(init?.headers)
    const c: Call = {
      method: init?.method ?? 'GET',
      path: u.pathname,
      query: Object.fromEntries(u.searchParams),
      pipelines: u.searchParams.getAll('pipeline'),
      errorTypes: u.searchParams.getAll('error_type'),
      body: typeof init?.body === 'string' ? JSON.parse(init.body) : null,
      text: typeof init?.body === 'string' ? init.body : null,
      auth: headers.get('Authorization'),
    }
    api.calls.push(c)
    const res = route(c)
    return c.path === '/events' && res.status === 404 && api.streams ? stream(api.streams, c, init?.signal) : res
  }
  return api
}
