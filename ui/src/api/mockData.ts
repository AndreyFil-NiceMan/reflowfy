// Synthetic demonstration data. Every pipeline, number and error below is invented and shaped
// like the real manager JSON; the UI labels it as mock data.
import type { FoundRecords, SearchableSource } from './schema'
import type {
  ArchivedDlqJob,
  ChildRun,
  DlqJob,
  ErrorGroup,
  Execution,
  ExecutionState,
  Job,
  JobState,
  Pipeline,
  Schedule,
  StepStat,
  TimelineStep,
} from './types'

export function rng(seed: number): () => number {
  let a = seed >>> 0
  return () => {
    a = (a + 0x6d2b79f5) >>> 0
    let t = a
    t = Math.imul(t ^ (t >>> 15), t | 1)
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61)
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296
  }
}

export function hash(text: string): number {
  let h = 2166136261
  for (let i = 0; i < text.length; i++) {
    h ^= text.charCodeAt(i)
    h = Math.imul(h, 16777619)
  }
  return h >>> 0
}

function uuid(r: () => number): string {
  const hex = () => Math.floor(r() * 16).toString(16)
  const part = (n: number) => Array.from({ length: n }, hex).join('')
  return `${part(8)}-${part(4)}-4${part(3)}-${'89ab'[Math.floor(r() * 4)]}${part(3)}-${part(12)}`
}

export const NOW = Date.now()
const MIN = 60_000
const HOUR = 60 * MIN
const iso = (t: number) => new Date(t).toISOString()

/** Next time a 5-field cron of the simple shapes used here fires after `from`. */
export function nextCron(cron: string, from: number): number {
  const [m, h] = cron.split(' ')
  const d = new Date(from)
  d.setSeconds(0, 0)
  for (let i = 0; i < 60 * 24 * 2; i++) {
    d.setMinutes(d.getMinutes() + 1)
    const mm = d.getMinutes()
    const hh = d.getHours()
    const minuteOk = m === '*' || (m.startsWith('*/') ? mm % Number(m.slice(2)) === 0 : mm === Number(m))
    const hourOk = h === '*' || (h.startsWith('*/') ? hh % Number(h.slice(2)) === 0 : hh === Number(h))
    if (minuteOk && hourOk) return d.getTime()
  }
  return from + HOUR
}

interface ScheduleSeed {
  name: string
  cron: string
  description: string
  params: Record<string, unknown>
  paused?: { reason: string; agoMin: number }
}

interface PipelineSeed extends Omit<Pipeline, 'schedules' | 'run_path' | 'computes_rate_limit' | 'computes_record_rate_limit'> {
  scheduleSeeds: ScheduleSeed[]
}

const PIPELINE_SEEDS: PipelineSeed[] = [
  {
    name: 'orders_to_kafka',
    folder: 'orders',
    kind: 'pull',
    description: 'Streams closed orders from the orders index to the order-events topic.',
    source: { type: 'elastic', summary: 'elastic · orders-* · docs_per_job 5 000 · snapshot' },
    destination: { type: 'kafka', summary: 'kafka · order-events · key {order_id}' },
    transformations: [
      { name: 'drop_test_tenants', mode: 'per_record' },
      { name: 'add_tax', mode: 'batch' },
      { name: 'to_order_event', mode: 'per_record' },
    ],
    parameters: [
      { name: 'since', type: 'date', required: true, description: 'Orders closed on or after this day.' },
      {
        name: 'filter_status',
        type: 'str',
        required: false,
        description: 'Which orders to send.',
        default: 'active',
        choices: ['active', 'inactive', 'all'],
      },
      { name: 'docs_per_job', type: 'int', required: false, description: 'Documents per job.', default: 5000 },
    ],
    rate_limit: 600,
    record_rate_limit: null,
    enable_duplicate_records: false,
    dedup_key: 'order_id',
    job_retry: { max_retries: 2, backoff_seconds: 30, multiplier: 2, max_backoff_seconds: 600 },
    records_per_job: null,
    end_hooks: ['on_execution_complete', 'on_execution_failed'],
    scheduleSeeds: [
      {
        name: 'nightly',
        cron: '20 2 * * *',
        description: 'Yesterday’s closed orders',
        params: { since: 'yesterday', filter_status: 'active' },
      },
    ],
  },
  {
    name: 'order_enrichment',
    folder: 'orders',
    kind: 'push',
    description: 'Looks up each pushed order in the pricing API and writes the enriched order back.',
    source: { type: 'push', summary: 'pushed records · 100 per job' },
    destination: { type: 'api', summary: 'api · PUT pricing-svc/orders/{order_id} · per record' },
    transformations: [
      { name: 'fetch_price', mode: 'async' },
      { name: 'apply_discounts', mode: 'per_record' },
    ],
    parameters: [
      {
        name: 'currency',
        type: 'str',
        required: false,
        description: 'Currency prices are returned in.',
        default: 'EUR',
        choices: ['EUR', 'USD', 'GBP', 'CHF'],
      },
    ],
    rate_limit: null,
    record_rate_limit: 3000,
    enable_duplicate_records: true,
    dedup_key: null,
    job_retry: null,
    records_per_job: 100,
    end_hooks: [],
    scheduleSeeds: [],
  },
  {
    name: 'customer_sync',
    folder: 'crm',
    kind: 'pull',
    description: 'Copies changed customers from the billing database into the CRM.',
    source: { type: 'sql', summary: 'sql · billing.customers · id ranges of 2 000', database: 'postgresql' },
    destination: { type: 'api', summary: 'api · POST crm-api/v2/customers/{customer_id} · per record' },
    transformations: [
      { name: 'normalise_phone', mode: 'per_record' },
      { name: 'map_to_crm_contact', mode: 'batch' },
    ],
    parameters: [
      {
        name: 'tenant',
        type: 'str',
        required: true,
        description: 'Billing tenant to sync.',
        choices: ['eu-west', 'us-east', 'apac'],
      },
      { name: 'updated_since', type: 'date', required: false, description: 'Only customers changed after this day.' },
      { name: 'dry_run', type: 'bool', required: false, description: 'Run everything but the send.', default: false },
    ],
    rate_limit: 120,
    record_rate_limit: 6000,
    enable_duplicate_records: false,
    dedup_key: 'customer_id',
    job_retry: { max_retries: 3, backoff_seconds: 60, multiplier: 2, max_backoff_seconds: 900 },
    records_per_job: null,
    end_hooks: ['on_execution_complete', 'on_execution_failed'],
    scheduleSeeds: [
      {
        name: 'eu_hourly',
        cron: '5 * * * *',
        description: 'EU tenant, changes in the last hour',
        params: { tenant: 'eu-west' },
      },
      {
        name: 'us_hourly',
        cron: '35 * * * *',
        description: 'US tenant, changes in the last hour',
        params: { tenant: 'us-east' },
        paused: { reason: 'CRM API returning 404 for merged contacts, INC-2291', agoMin: 52 },
      },
    ],
  },
  {
    name: 'contact_dedup',
    folder: 'crm',
    kind: 'push',
    description: 'Merges pushed contact records and starts customer_sync for the survivors.',
    source: { type: 'push', summary: 'pushed records · 250 per job' },
    destination: { type: 'pipeline', summary: 'pipeline · customer_sync' },
    transformations: [{ name: 'pick_survivor', mode: 'per_record' }],
    parameters: [],
    rate_limit: null,
    record_rate_limit: null,
    enable_duplicate_records: false,
    dedup_key: 'contact_id',
    job_retry: null,
    records_per_job: 250,
    end_hooks: [],
    scheduleSeeds: [],
  },
  {
    name: 'catalog_snapshot',
    folder: 'search',
    kind: 'pull',
    description: 'Publishes a snapshot of the product catalogue for the search indexer.',
    source: { type: 'sql', summary: 'sql · catalog.products · id ranges of 10 000', database: 'mysql' },
    destination: { type: 'kafka', summary: 'kafka · catalog-snapshots · value data' },
    transformations: [
      { name: 'flatten_variants', mode: 'batch' },
      { name: 'strip_internal_fields', mode: 'batch' },
    ],
    parameters: [
      {
        name: 'market',
        type: 'str',
        required: false,
        description: 'Market whose prices are included.',
        default: 'de',
        choices: ['de', 'fr', 'nl', 'ch'],
      },
    ],
    rate_limit: null,
    record_rate_limit: null,
    enable_duplicate_records: true,
    dedup_key: null,
    job_retry: null,
    records_per_job: null,
    end_hooks: [],
    scheduleSeeds: [
      { name: 'quarter_hourly', cron: '*/15 * * * *', description: 'Every market, every 15 minutes', params: { market: 'de' } },
    ],
  },
  {
    name: 'invoice_export',
    folder: 'finance',
    kind: 'pull',
    description: 'Reads the day’s invoice files from S3 and posts them to the ledger service.',
    source: { type: 's3', summary: 's3 · invoices-raw/{date}/ · one job per file' },
    destination: { type: 'api', summary: 'api · POST ledger/v1/invoices · per job' },
    transformations: [
      { name: 'parse_csv', mode: 'batch' },
      { name: 'validate_vat', mode: 'per_record' },
    ],
    parameters: [
      { name: 'date', type: 'date', required: true, description: 'Invoice day to export.' },
      { name: 'include_credit_notes', type: 'bool', required: false, description: 'Also export credit notes.', default: true },
    ],
    rate_limit: 30,
    record_rate_limit: null,
    enable_duplicate_records: false,
    dedup_key: 'invoice_number',
    job_retry: { max_retries: 2, backoff_seconds: 120, multiplier: 2, max_backoff_seconds: 600 },
    records_per_job: null,
    end_hooks: ['on_execution_complete', 'on_execution_failed'],
    scheduleSeeds: [
      { name: 'daily', cron: '10 3 * * *', description: 'Yesterday’s invoices', params: { date: 'yesterday' } },
    ],
  },
  {
    name: 'fx_rates_ingest',
    folder: 'finance',
    kind: 'pull',
    description: 'Pulls exchange rates from the rates API and publishes them to fx-rates.',
    source: { type: 'api', summary: 'id_based_api · rates-api/latest · one job per base currency' },
    destination: { type: 'kafka', summary: 'kafka · fx-rates' },
    transformations: [{ name: 'to_rate_event', mode: 'batch' }],
    parameters: [],
    rate_limit: null,
    record_rate_limit: null,
    enable_duplicate_records: true,
    dedup_key: null,
    job_retry: { max_retries: 4, backoff_seconds: 10, multiplier: 2, max_backoff_seconds: 120 },
    records_per_job: null,
    end_hooks: [],
    scheduleSeeds: [{ name: 'five_minutes', cron: '*/5 * * * *', description: 'Latest rates', params: {} }],
  },
  {
    name: 'audit_log_archive',
    folder: 'ops',
    kind: 'pull',
    description: 'Moves audit events older than 30 days from Elasticsearch to the archive topic.',
    source: { type: 'elastic', summary: 'elastic · audit-* · range windows on @timestamp' },
    destination: { type: 'kafka', summary: 'kafka · audit-archive · gzip' },
    transformations: [{ name: 'redact_ip', mode: 'per_record' }],
    parameters: [
      { name: 'older_than_days', type: 'int', required: false, description: 'Archive events older than this.', default: 30 },
    ],
    rate_limit: 240,
    record_rate_limit: null,
    enable_duplicate_records: true,
    dedup_key: null,
    job_retry: null,
    records_per_job: null,
    end_hooks: [],
    scheduleSeeds: [{ name: 'hourly', cron: '45 * * * *', description: 'Rolling 30-day cut-off', params: {} }],
  },
  {
    name: 'returns_backfill',
    folder: 'orders',
    kind: 'pull',
    description: 'One-off: re-sends returns from 2026 Q3 after the schema change.',
    source: { type: 'sql', summary: 'sql · returns · id ranges of 5 000', database: 'oracle' },
    destination: { type: 'kafka', summary: 'kafka · return-events' },
    transformations: [{ name: 'upgrade_schema_v3', mode: 'batch' }],
    parameters: [
      { name: 'from_day', type: 'date', required: true, description: 'First day to backfill.' },
      { name: 'to_day', type: 'date', required: true, description: 'Last day to backfill.' },
    ],
    rate_limit: 300,
    record_rate_limit: null,
    enable_duplicate_records: false,
    dedup_key: 'return_id',
    job_retry: null,
    records_per_job: null,
    end_hooks: [],
    scheduleSeeds: [],
  },
]

const r = rng(20261216)

/** The next five times a cron fires. */
export function upcoming(cron: string, from: number): string[] {
  const times: string[] = []
  for (let at = from; times.length < 5; ) {
    at = nextCron(cron, at)
    times.push(iso(at))
  }
  return times
}

export const SCHEDULES: Schedule[] = PIPELINE_SEEDS.flatMap((p) =>
  p.scheduleSeeds.map((s) => ({
    pipeline_name: p.name,
    schedule_name: s.name,
    cron: s.cron,
    description: s.description,
    enabled: true,
    paused: Boolean(s.paused),
    paused_at: s.paused ? iso(NOW - s.paused.agoMin * MIN) : null,
    paused_reason: s.paused?.reason ?? null,
    next_run_at: iso(nextCron(s.cron, NOW)),
    last_run_at: null,
    last_execution_id: null,
    last_state: null,
    params: s.params,
    upcoming_runs: s.paused ? [] : upcoming(s.cron, NOW),
  })),
)

export const PIPELINES: Pipeline[] = PIPELINE_SEEDS.map(({ scheduleSeeds: _seeds, ...p }) => ({
  ...p,
  computes_rate_limit: false,
  computes_record_rate_limit: false,
  schedules: SCHEDULES.filter((s) => s.pipeline_name === p.name),
  run_path: `/pipelines/${p.folder ? `${p.folder}/` : ''}${p.name}/run`,
}))

const ERRORS: Record<string, { type: string; message: string }[]> = {
  customer_sync: [
    {
      type: 'PermanentDestinationError',
      message: 'record 14 of 2000: HTTP 404 Not Found (application/json, 812 bytes)',
    },
    { type: 'TimeoutError', message: 'timed out after 30s' },
  ],
  orders_to_kafka: [{ type: 'SourceError', message: 'No search context found for id [41] (PIT expired)' }],
  invoice_export: [
    { type: 'RecordValidationError', message: 'record 3 of 50 does not match TypedRecord[Invoice]: data.vat_rate: missing' },
  ],
  order_enrichment: [{ type: 'RecordDestinationError', message: 'fetch_price: record 7 of 100: ConnectError' }],
  fx_rates_ingest: [{ type: 'DestinationError', message: 'KafkaTimeoutError: batch for fx-rates-0 expired' }],
  returns_backfill: [{ type: 'StepOutputError', message: 'upgrade_schema_v3 returned a record without data.refund (culprit_index 12)' }],
}

interface RunSeed {
  pipeline: string
  state: ExecutionState
  agoMin: number
  durationMin: number
  totalJobs: number
  progress?: number
  failed?: number
  dedup?: number
  trigger?: Execution['triggered_by']
  mode?: Execution['mode']
  error?: string
  params?: Record<string, unknown>
  parent?: number
  reason?: string
  /** Set for this run; else the pipeline's own. */
  recordRate?: number
}

const RUNS: RunSeed[] = [
  // Running now
  { pipeline: 'returns_backfill', state: 'running', agoMin: 96, durationMin: 0, totalJobs: 4820, progress: 0.62, failed: 3, recordRate: 90_000, reason: 'Finance needs Q3 returns rebuilt after the refund-code fix (FIN-812). Kept at 90,000 records a minute so the warehouse can take the nightly load at the same time.', params: { from_day: '2026-07-01', to_day: '2026-09-30' } },
  { pipeline: 'customer_sync', state: 'running', agoMin: 11, durationMin: 0, totalJobs: 1240, progress: 0.41, failed: 118, trigger: 'schedule', params: { tenant: 'eu-west' } },
  { pipeline: 'audit_log_archive', state: 'running', agoMin: 6, durationMin: 0, totalJobs: 380, progress: 0.78, trigger: 'schedule' },
  { pipeline: 'order_enrichment', state: 'running', agoMin: 2, durationMin: 0, totalJobs: 64, progress: 0.2, trigger: 'pipeline_start', parent: 0, params: { currency: 'EUR', records: { count: 6400 } } },
  { pipeline: 'orders_to_kafka', state: 'paused', agoMin: 47, durationMin: 0, totalJobs: 2210, progress: 0.33, reason: 'Replay December orders into the new topic', params: { since: '2026-12-01', filter_status: 'all' } },
  { pipeline: 'catalog_snapshot', state: 'pending', agoMin: 0, durationMin: 0, totalJobs: 0, trigger: 'schedule', params: { market: 'de' } },
  // Finished, newest first
  { pipeline: 'fx_rates_ingest', state: 'completed', agoMin: 4, durationMin: 1, totalJobs: 12, trigger: 'schedule' },
  { pipeline: 'catalog_snapshot', state: 'completed', agoMin: 16, durationMin: 6, totalJobs: 210, trigger: 'schedule', params: { market: 'de' } },
  { pipeline: 'fx_rates_ingest', state: 'completed', agoMin: 9, durationMin: 1, totalJobs: 12, trigger: 'schedule' },
  { pipeline: 'customer_sync', state: 'failed', agoMin: 71, durationMin: 22, totalJobs: 1180, failed: 402, trigger: 'schedule', error: '402 jobs failed: PermanentDestinationError (CRM API 404)', params: { tenant: 'us-east' } },
  { pipeline: 'contact_dedup', state: 'completed', agoMin: 58, durationMin: 4, totalJobs: 26, dedup: 9, params: { records: { count: 6400 } } },
  { pipeline: 'audit_log_archive', state: 'completed', agoMin: 66, durationMin: 14, totalJobs: 380, trigger: 'schedule' },
  { pipeline: 'catalog_snapshot', state: 'completed', agoMin: 31, durationMin: 6, totalJobs: 210, trigger: 'schedule', params: { market: 'de' } },
  { pipeline: 'order_enrichment', state: 'cancelled', agoMin: 140, durationMin: 3, totalJobs: 300, progress: 0.4, error: 'Cancelled by operator', params: { currency: 'USD', records: { count: 30000 } } },
  { pipeline: 'customer_sync', state: 'completed', agoMin: 131, durationMin: 18, totalJobs: 1120, dedup: 240, trigger: 'schedule', params: { tenant: 'eu-west' } },
  { pipeline: 'invoice_export', state: 'failed', agoMin: 12 * 60 + 40, durationMin: 9, totalJobs: 84, failed: 2, trigger: 'schedule', error: '2 jobs failed: RecordValidationError', params: { date: '2026-12-15' } },
  { pipeline: 'orders_to_kafka', state: 'completed', agoMin: 13 * 60 + 30, durationMin: 41, totalJobs: 2402, dedup: 31, trigger: 'schedule', params: { since: '2026-12-15', filter_status: 'active' } },
  { pipeline: 'fx_rates_ingest', state: 'failed', agoMin: 3 * 60 + 5, durationMin: 2, totalJobs: 12, failed: 12, trigger: 'schedule', error: '12 jobs failed: DestinationError' },
  { pipeline: 'audit_log_archive', state: 'completed', agoMin: 186, durationMin: 13, totalJobs: 372, trigger: 'schedule' },
  { pipeline: 'catalog_snapshot', state: 'completed', agoMin: 241, durationMin: 7, totalJobs: 208, trigger: 'dlq', reason: 'Swiss market snapshot for the 04:00 import', params: { market: 'ch' } },
  { pipeline: 'customer_sync', state: 'completed', agoMin: 5 * 60 + 5, durationMin: 17, totalJobs: 1090, trigger: 'schedule', params: { tenant: 'apac' } },
  { pipeline: 'returns_backfill', state: 'failed', agoMin: 26 * 60, durationMin: 64, totalJobs: 4820, failed: 4820 - 3100, error: 'The manager stopped while planning this execution; run it again', params: { from_day: '2026-07-01', to_day: '2026-09-30' } },
  { pipeline: 'invoice_export', state: 'completed', agoMin: 36 * 60 + 50, durationMin: 8, totalJobs: 81, trigger: 'schedule', params: { date: '2026-12-14' } },
  { pipeline: 'orders_to_kafka', state: 'completed', agoMin: 37 * 60 + 40, durationMin: 39, totalJobs: 2380, trigger: 'schedule', params: { since: '2026-12-14', filter_status: 'active' } },
  // Its source had nothing: a whole plan with no jobs
  { pipeline: 'invoice_export', state: 'completed', agoMin: 25, durationMin: 0, totalJobs: 0, params: { date: '2026-12-20' } },
]

function jobCounts(seed: RunSeed): Record<JobState, number> {
  const counts: Record<JobState, number> = {
    pending: 0,
    dispatched: 0,
    running: 0,
    completed: 0,
    failed: seed.failed ?? 0,
    deduplicated: seed.dedup ?? 0,
    cancelled: 0,
  }
  const total = seed.totalJobs
  if (seed.state === 'completed' || seed.state === 'failed') {
    counts.completed = total - counts.failed - counts.deduplicated
  } else if (seed.state === 'cancelled') {
    const done = Math.round(total * (seed.progress ?? 0.5))
    counts.completed = done
    counts.cancelled = total - done
  } else if (seed.state === 'running' || seed.state === 'paused') {
    const done = Math.round(total * (seed.progress ?? 0.5))
    counts.completed = Math.max(0, done - counts.failed - counts.deduplicated)
    const left = total - done
    if (seed.state === 'running') {
      counts.running = Math.min(left, Math.max(1, Math.round(total * 0.04)))
      counts.dispatched = Math.min(left - counts.running, Math.round(total * 0.05))
    }
    counts.pending = left - counts.running - counts.dispatched
  }
  return counts
}

function rateHistory(seed: RunSeed, rand: () => number): number[] {
  const base = seed.totalJobs / Math.max(30, seed.agoMin || 30)
  return Array.from({ length: 30 }, (_, i) => {
    let v = base * (0.75 + rand() * 0.5)
    if (seed.pipeline === 'customer_sync' && i > 19) v *= 0.35 // the 404s start
    if (seed.state === 'paused' && i > 22) v = 0
    return Math.max(0, Math.round(v))
  })
}

export const EXECUTIONS: Execution[] = []

RUNS.forEach((seed, i) => {
  const id = uuid(r)
  const created = NOW - seed.agoMin * MIN - 20_000
  const counts = jobCounts(seed)
  const finished = ['completed', 'failed', 'cancelled'].includes(seed.state)
  const pipeline = PIPELINES.find((p) => p.name === seed.pipeline)!
  const perJob = pipeline.kind === 'push' ? pipeline.records_per_job ?? 100 : 1800 + Math.floor(r() * 900)
  const doneJobs = counts.completed + counts.failed + counts.deduplicated
  const recordsIn = doneJobs * perJob
  const skipped = Math.round(recordsIn * (seed.pipeline === 'orders_to_kafka' ? 0.021 : seed.pipeline === 'customer_sync' ? 0.004 : 0.0007))
  const dedupRecords = counts.deduplicated * perJob + Math.round(recordsIn * (pipeline.enable_duplicate_records ? 0 : 0.003))
  const failedRecords = counts.failed * perJob
  const plan = seed.state !== 'pending'
  EXECUTIONS.push({
    execution_id: id,
    pipeline_name: seed.pipeline,
    state: seed.state,
    mode: seed.mode ?? 'distributed',
    records_known: true,
    triggered_by: seed.trigger ?? 'api',
    created_at: iso(created),
    started_at: plan ? iso(created + 1800) : null,
    completed_at: finished ? iso(created + seed.durationMin * MIN + 40_000) : null,
    plan_complete: plan && !(seed.error ?? '').includes('planning'),
    total_jobs: seed.totalJobs,
    jobs: counts,
    jobs_retry_scheduled: seed.pipeline === 'customer_sync' && seed.state === 'running' ? 14 : 0,
    records_in: recordsIn,
    records_out: Math.max(0, recordsIn - skipped - dedupRecords - failedRecords),
    records_skipped: skipped,
    records_deduplicated: dedupRecords,
    rate_limit: pipeline.rate_limit,
    record_rate_limit: seed.recordRate ?? pipeline.record_rate_limit,
    reason: seed.reason ?? null,
    in_flight: seed.state === 'running' ? counts.running + counts.dispatched : 0,
    max_in_flight: 1000,
    checkpoints_total: Math.ceil(seed.totalJobs / 500),
    checkpoints_done: finished ? Math.ceil(seed.totalJobs / 500) : Math.floor((Math.ceil(seed.totalJobs / 500)) * (seed.progress ?? 0)),
    depth: seed.parent !== undefined ? 1 : 0,
    parent_execution_id: seed.parent !== undefined ? EXECUTIONS[seed.parent]?.execution_id ?? null : null,
    children: [],
    child_counts: {},
    hooks: finished && pipeline.end_hooks.length > 0
      ? {
          fired_at: iso(created + seed.durationMin * MIN + 42_000),
          finished_at: iso(created + seed.durationMin * MIN + 44_500),
          error: seed.pipeline === 'invoice_export' && seed.state === 'failed' ? 'on_execution_failed raised ConnectError: ledger notify endpoint unreachable' : null,
        }
      : null,
    error_message: seed.error ?? null,
    runtime_params: { ...(seed.params ?? {}), ...(i === 0 ? { api_token: '***' } : {}) },
    rate_history: rateHistory(seed, r),
    record_rate: null,
    stats_read: true,
  })
})

// Lineage: the backfill's jobs start order_enrichment runs; contact_dedup starts customer_sync.
function link(parentIdx: number, child: ChildRun) {
  const parent = EXECUTIONS[parentIdx]
  parent.children.push(child)
  parent.child_counts[child.status] = (parent.child_counts[child.status] ?? 0) + 1
}
link(0, {
  execution_id: EXECUTIONS[3].execution_id,
  pipeline_name: 'order_enrichment',
  status: 'started',
  state: 'running',
  records: 6400,
  depth: 1,
  error: null,
})
link(0, {
  execution_id: '7d1e0c55-3a2b-4c0e-9f61-0b9d2a4e8c11',
  pipeline_name: 'order_enrichment',
  status: 'pending',
  state: null,
  records: 2100,
  depth: 1,
  error: null,
})
link(10, {
  execution_id: EXECUTIONS[14].execution_id,
  pipeline_name: 'customer_sync',
  status: 'started',
  state: 'completed',
  records: 1120,
  depth: 1,
  error: null,
})
link(10, {
  execution_id: 'c5b0f2e7-1d84-4a37-8e2f-6a9d0b3c4e75',
  pipeline_name: 'customer_sync',
  status: 'failed',
  state: null,
  records: 18,
  depth: 1,
  error: "Pipeline 'customer_sync': parameter 'tenant' is required",
})

// Last run per schedule
for (const s of SCHEDULES) {
  const last = EXECUTIONS.find(
    (e) => e.pipeline_name === s.pipeline_name && e.triggered_by === 'schedule' && e.state !== 'pending',
  )
  if (last) {
    s.last_run_at = last.created_at
    s.last_execution_id = last.execution_id
    s.last_state = last.state
  }
}

export function errorsFor(e: Execution): ErrorGroup[] {
  if (e.jobs.failed === 0) return []
  const kinds = ERRORS[e.pipeline_name] ?? [{ type: 'TransformationError', message: 'step raised ValueError' }]
  const rand = rng(hash(e.execution_id))
  let left = e.jobs.failed
  return kinds.map((k, i) => {
    const count = i === kinds.length - 1 ? left : Math.max(1, Math.round(left * 0.86))
    left -= count
    const first = Date.parse(e.started_at ?? e.created_at) + Math.floor(rand() * 10) * MIN
    return {
      error_type: k.type,
      retry_type: k.type,
      message: k.message,
      count,
      first_seen: iso(first),
      last_seen: iso(Math.min(NOW, first + 20 * MIN + rand() * HOUR)),
      sample_job_id: jobAt(e, firstFailedIndex(e)).job_id,
    }
  }).filter((g) => g.count > 0)
}

function stateAt(e: Execution, index: number): JobState {
  // A deterministic permutation of job positions onto the state counts.
  const n = e.total_jobs
  const p = (index * 7919 + 13) % n
  let acc = 0
  const order: JobState[] = ['completed', 'deduplicated', 'failed', 'cancelled', 'running', 'dispatched', 'pending']
  for (const s of order) {
    acc += e.jobs[s]
    if (p < acc) return s
  }
  return 'pending'
}

function firstFailedIndex(e: Execution): number {
  for (let i = 0; i < Math.min(e.total_jobs, 20000); i++) if (stateAt(e, i) === 'failed') return i
  return 0
}

const NEVER_RETRY = new Set([
  'PermanentDestinationError',
  'RecordValidationError',
  'StepOutputError',
  'KeyError',
  'TypeError',
  'ValueError',
  'TemplateError',
])

export function jobAt(e: Execution, index: number): Job {
  const rand = rng(hash(e.execution_id) + index)
  // Taken first: it stays the job's while a running demo's jobs change state.
  const jobId = uuid(rand)
  const state = stateAt(e, index)
  const pipeline = PIPELINES.find((p) => p.name === e.pipeline_name)!
  const perJob = pipeline.kind === 'push' ? pipeline.records_per_job ?? 100 : 1800 + Math.floor(rand() * 900)
  const ran = state === 'completed' || state === 'failed' || state === 'deduplicated' || state === 'running'
  const created = Date.parse(e.created_at) + 1500 + Math.floor(index / 500) * 900
  const duration = ran ? Math.round(1200 + rand() * 9000) : null
  const errs = ERRORS[e.pipeline_name] ?? [{ type: 'TransformationError', message: 'step raised ValueError' }]
  const err = state === 'failed' ? errs[rand() < 0.86 ? 0 : errs.length - 1] : null
  const fetched = ran ? perJob : 0
  const skipReasons: Record<string, number> = {}
  if (ran && e.pipeline_name === 'orders_to_kafka') skipReasons['test tenant'] = Math.round(perJob * 0.02)
  if (ran && e.pipeline_name === 'customer_sync') skipReasons['invalid data.phone: string_pattern_mismatch'] = Math.round(rand() * 9)
  if (ran && e.pipeline_name === 'order_enrichment' && rand() < 0.3) skipReasons['TimeoutError'] = 1
  const skipped = Object.values(skipReasons).reduce((a, b) => a + b, 0)
  const dedup = state === 'deduplicated' ? fetched - skipped : !pipeline.enable_duplicate_records && ran ? Math.round(rand() * 6) : 0
  const steps: StepStat[] = []
  if (ran) {
    let n = fetched
    if (e.pipeline_name === 'invoice_export') {
      steps.push({ name: 'record_type', mode: 'validate', records_in: n, records_out: n, duration_ms: 4, concurrency: null, skip_reasons: {} })
    }
    pipeline.transformations.forEach((t, ti) => {
      const out = ti === 0 ? n - skipped : n
      steps.push({
        name: t.name,
        mode: t.mode,
        records_in: n,
        records_out: out,
        duration_ms: Math.round((t.mode === 'async' ? 900 : 120) + rand() * 700),
        concurrency: t.mode === 'async' ? 16 : null,
        skip_reasons: ti === 0 ? skipReasons : {},
      })
      n = out
    })
    if (pipeline.destination.type === 'pipeline') {
      steps.push({ name: 'fan_out', mode: 'route', records_in: n, records_out: n, duration_ms: 3, concurrency: 16, skip_reasons: {} })
    }
  }
  // never_retry types (bad data, bugs, a permanent 4xx) fail on the first attempt.
  const neverRetried = err ? NEVER_RETRY.has(err.type) : false
  const retries = state === 'failed' && pipeline.job_retry && !neverRetried ? pipeline.job_retry.max_retries : 0
  const started: Record<string, { runs: number; records: number }> = {}
  if (e.children.length && ran && state !== 'failed') {
    started[e.children[0].pipeline_name] = { runs: 1, records: Math.round(fetched * 0.4) }
  }
  const source = {
    type: pipeline.source.type,
    slice:
      pipeline.source.type === 'sql'
        ? `id >= ${index * 2000} AND id < ${(index + 1) * 2000}`
        : pipeline.source.type === 'elastic'
          ? `search_after [${1733000000000 + index * 86400}] · size 5000`
          : pipeline.source.type === 's3'
            ? `invoices-raw/2026-12-15/part-${String(index).padStart(4, '0')}.csv`
            : pipeline.source.type === 'push'
              ? `${perJob} pushed records (job ${index + 1})`
              : `base=${['EUR', 'USD', 'GBP', 'CHF', 'JPY', 'SEK'][index % 6]}`,
  }
  const batch = Math.floor(index / 500) + 1
  return {
    job_id: jobId,
    execution_id: e.execution_id,
    state,
    batch_number: batch,
    attempts: state === 'pending' || state === 'dispatched' || state === 'cancelled' ? 0 : 1,
    created_at: iso(created),
    updated_at: iso(created + (duration ?? 0) + 4000),
    duration_ms: state === 'running' ? null : duration,
    error_type: err?.type ?? null,
    error_message: err?.message ?? null,
    error_traceback: err ? tracebackOf(e.pipeline_name, err) : null,
    source,
    payload: {
      schema_version: 2,
      execution_id: e.execution_id,
      job_id: jobId,
      pipeline_name: e.pipeline_name,
      source: { type: source.type, config: { slice: source.slice } },
      metadata: { runtime_params: e.runtime_params, batch_number: batch },
    },
    payload_truncated: pipeline.source.type === 'push' && perJob > 20 ? { 'source.config.records': perJob } : {},
    stats: {
      records_fetched: fetched,
      records_sent: state === 'completed' ? Math.max(0, fetched - skipped - dedup) : 0,
      records_skipped: skipped,
      records_deduplicated: dedup,
      record_skip_reasons: skipReasons,
      steps,
      timeline: ran && state !== 'running' ? timelineOf(steps, duration ?? 1000, fetched, dedup, state) : [],
      step_retries: state === 'failed' && !neverRetried ? { [`destination:${pipeline.destination.type === 'api' ? 'ApiDestination' : 'KafkaDestination'}`]: 2 } : {},
      retry_count: retries,
      trace_id: null,
      error_history: err
        ? Array.from({ length: retries + 1 }, (_, k) => ({
            type: err.type,
            message: err.message,
            at: iso(created + (k + 1) * 45_000 * 2 ** k),
            trace_id: null,
          }))
        : [],
      retry_scheduled: false,
      retry_in_seconds: null,
      skip_reason: null,
      started_pipelines: started,
      destinations: pipeline.destination.type === 'pipeline' ? 1 : null,
      destination_type: pipeline.destination.type,
      send_ms: null,
    },
  }
}

const tracebackOf = (pipeline: string, err: { type: string; message: string }) =>
  `Traceback (most recent call last):
  File "/opt/venv/lib/python3.12/site-packages/reflowfy/execution/job_runner.py", line 412, in run_job_records_async
    destination = await _resolve_destination(pipeline, records, runtime_params, applied_steps, timeline=timeline)
  File "/app/src/pipelines/${pipeline}.py", line 57, in run
    raise ${err.type}(describe(response), retry_after=retry_after_seconds(response.headers))
${err.type}: ${err.message}`

/** The fetch, each step, the duplicate check and the send, one after the other. */
function timelineOf(steps: StepStat[], total: number, fetched: number, dedup: number, state: string): TimelineStep[] {
  const line: TimelineStep[] = []
  let at = 0
  const add = (step: string, ms: number, records_in: number | null, records_out: number | null, failed = false, mode: string | null = null) => {
    line.push({ step, start_ms: at, duration_ms: ms, mode, records_in, records_out, failed })
    at += ms
  }
  add('source.fetch', Math.round(total * 0.18), null, fetched)
  for (const s of steps) add(s.mode === 'route' ? `route ${s.name}` : s.mode === 'validate' ? 'record_type.validate' : `transform ${s.name}`, s.duration_ms, s.records_in, s.records_out, false, s.mode)
  const left = steps.at(-1)?.records_out ?? fetched
  if (dedup > 0) add('dedup', Math.max(4, Math.round(total * 0.03)), left, left - dedup)
  if (state !== 'deduplicated') add('destination.send', Math.max(20, total - at), null, null, state === 'failed')
  return line
}

export const DLQ: DlqJob[] = [
  {
    job_id: uuid(r),
    pipeline_name: 'customer_sync',
    status: 'pending',
    scheduled_for: iso(NOW + 38 * MIN),
    created_at: iso(NOW - 50 * MIN),
    rate_limit: 60,
    record_rate_limit: 1200,
    reason: 'Re-run US tenant after CRM fix is deployed',
    error: null,
    job_payload: { tenant: 'us-east', updated_since: '2026-12-16' },
    execution_id: null,
  },
  {
    job_id: uuid(r),
    pipeline_name: 'invoice_export',
    status: 'pending',
    scheduled_for: iso(NOW + 4 * HOUR + 10 * MIN),
    created_at: iso(NOW - 9 * HOUR),
    rate_limit: null,
    record_rate_limit: null,
    reason: 'Retry 2026-12-15 once VAT rates are corrected',
    error: null,
    job_payload: { date: '2026-12-15', include_credit_notes: true },
    execution_id: null,
  },
  {
    job_id: uuid(r),
    pipeline_name: 'catalog_snapshot',
    status: 'pending',
    scheduled_for: iso(NOW - 3 * MIN),
    created_at: iso(NOW - 2 * HOUR),
    rate_limit: null,
    record_rate_limit: null,
    reason: 'Swiss market snapshot for the 08:00 price change',
    error: null,
    job_payload: { market: 'ch' },
    execution_id: null,
  },
  {
    job_id: uuid(r),
    pipeline_name: 'orders_to_kafka',
    status: 'pending',
    scheduled_for: iso(NOW + 21 * HOUR),
    created_at: iso(NOW - 26 * MIN),
    rate_limit: 0,
    record_rate_limit: 30_000,
    reason: 'Inactive orders, after the paused run finishes',
    error: null,
    job_payload: { since: '2026-12-01', filter_status: 'inactive' },
    execution_id: null,
  },
]

export const ARCHIVE: ArchivedDlqJob[] = [
  {
    job_id: uuid(r),
    pipeline_name: 'catalog_snapshot',
    archived_at: EXECUTIONS[19].created_at,
    outcome: 'completed',
    rate_limit: null,
    record_rate_limit: null,
    reason: 'Swiss market snapshot for the 04:00 import',
    // From its first try; the second one started the run.
    error: 'Pipeline \'catalog_snapshot\' is not registered',
    execution_id: EXECUTIONS[19].execution_id,
    job_payload: { market: 'ch' },
  },
  {
    job_id: uuid(r),
    pipeline_name: 'returns_backfill',
    archived_at: iso(NOW - 30 * HOUR),
    outcome: 'cancelled',
    rate_limit: 300,
    record_rate_limit: null,
    reason: 'Backfill window moved to Q3; replaced by a direct run',
    error: null,
    execution_id: null,
    job_payload: { from_day: '2026-06-01', to_day: '2026-06-30' },
  },
  {
    job_id: uuid(r),
    pipeline_name: 'legacy_price_feed',
    archived_at: iso(NOW - 44 * HOUR),
    outcome: 'failed',
    rate_limit: null,
    record_rate_limit: null,
    reason: 'Prices for the EMEA autumn catalogue',
    error: 'Pipeline \'legacy_price_feed\' is no longer registered; archived after 3 attempts',
    execution_id: null,
    job_payload: { region: 'emea' },
  },
]

// ---- Archaeologist -------------------------------------------------------------------------

export const SEARCHABLE: SearchableSource[] = [
  { name: 'orders_archive', url: 'https://es-archive:9200', index: 'orders-*' },
  { name: 'customers', url: 'https://es-crm:9200', index: 'customers' },
]

/** What the demo finds, whatever it is asked. */
export const foundIn = (s: { source: string; index: string; id_field: string; query: Record<string, unknown> }): FoundRecords => ({
  source: s.source,
  index: s.index,
  id_field: s.id_field,
  query: s.query,
  pit_id: 'demo',
  digest: 'demo',
  records: 12480,
  documents: 12533,
  repeated: 41,
  without_id: 12,
  samples: Array.from({ length: 10 }, (_, i) => `ORD-2026-${48211 + i * 37}`),
  minutes: 30,
})
