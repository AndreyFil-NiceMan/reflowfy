// A deployment in memory: the routes the console calls on the API, answered the way the API
// answers them (shapes taken from reflowfy/api and the manager routes it forwards). Every request
// is kept in `calls`, so a test can say what the console sent.
import { vi } from 'vitest'

type Row = Record<string, unknown>

export interface Call {
  method: string
  path: string
  query: Record<string, string>
  body: unknown
  auth: string | null
}

const ago = (minutes: number) => new Date(Date.now() - minutes * 60_000).toISOString().replace('Z', '')

export function execution(over: Row = {}): Row {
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
    no_data: false,
    parent_execution_id: null,
    depth: 0,
    mode: 'distributed',
    plan_complete: true,
    records_in: 400,
    records_out: 390,
    records_skipped: 10,
    records_deduplicated: 0,
    hooks_fired_at: null,
    hooks_finished_at: null,
    hook_error: null,
    ...over,
  }
}

export function stats(e: Row, over: Row = {}): Row {
  return {
    ...e,
    jobs_pending: 2,
    jobs_running: 2,
    jobs_cancelled: 0,
    jobs_retry_scheduled: 0,
    checkpoints: [{ batch_number: 0, state: 'completed' }, { batch_number: 1, state: 'running' }],
    child_pipelines: { counts: {}, runs: [] },
    hooks: { fired_at: null, finished_at: null, error: null },
    runtime_params: { region: 'eu' },
    ...over,
  }
}

/** GET /system/health of a distributed deployment: two workers online (one busy), one stale,
 * and partition 2 held by nobody. */
export function systemHealth(over: Row = {}): Row {
  const worker = (id: string, status: string, partitions: number[], job: string | null, beat: number): Row => ({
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

export const PIPELINE: Row = {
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
  has_end_hook: true,
  enable_duplicate_records: false,
  dedup_key: 'order_id',
  job_retry: { max_retries: 2, backoff_seconds: 30, multiplier: 2, max_backoff_seconds: 600 },
  runtime_parameters: [],
}

export const PUSH_PIPELINE: Row = {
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
  enable_duplicate_records: true,
  dedup_key: null,
  job_retry: null,
  records_per_job: 50,
}

export const SCHEDULE: Row = {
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

export interface FakeApi {
  calls: Call[]
  db: {
    config: Row | null
    pipelines: Row[]
    schedules: Row[]
    executions: Row[]
    stats: Map<string, Row>
    jobs: Map<string, Row[]>
    /** `/executions/{id}/errors?group=error_type` rows. */
    errors: Map<string, Row[]>
    dlq: Row[]
    archive: Row[]
    /** `/stats/overview?since=` hourly rows and `/stats/errors` groups; null: the routes answer
     * 404, as a manager from before them (the console falls back to the executions). */
    day: { hourly: Row[]; groups: Row[] } | null
    /** `/system/health`; null: 404, as a manager from before the route. */
    health: Row | null
  }
  /** Answer `method path` (a regex on the path) with this status and body instead. */
  fail(method: string, route: RegExp, status: number, body?: unknown): void
  /** The requests made to a route, method and path regex. */
  sent(method: string, route: RegExp): Call[]
  token: string | null
  fetch: ReturnType<typeof vi.fn>
}

/** Install a fake API as `fetch`. `token`: the API wants this bearer token (else no auth). */
export function fakeApi(opts: { token?: string | null; seed?: boolean } = {}): FakeApi {
  const seed = opts.seed ?? true
  const failures: { method: string; route: RegExp; status: number; body: unknown }[] = []
  const api: FakeApi = {
    calls: [],
    token: opts.token ?? null,
    db: {
      config: { version: '9.9.9', auth: Boolean(opts.token), kibana_url: null },
      pipelines: seed ? [structuredClone(PIPELINE), structuredClone(PUSH_PIPELINE)] : [],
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
                [
                  {
                    error_type: 'DestinationError',
                    count: 2,
                    executions: 1,
                    pipelines: ['orders_sync'],
                    first_failed_at: ago(21),
                    last_failed_at: ago(20),
                    sample_job_id: 'j-f1',
                    sample_execution_id: 'e-done-0002',
                    sample_error_message: 'DestinationError: HTTP 503 Service Unavailable',
                  },
                ],
              ],
            ]
          : [],
      ),
      dlq: seed
        ? [
            {
              id: 7,
              pipeline_name: 'orders_sync',
              status: 'pending',
              scheduled_at: new Date(Date.now() + 600_000).toISOString().replace('Z', ''),
              created_at: ago(3),
              error_message: '',
              job_payload: { region: 'us' },
              execution_id: null,
            },
          ]
        : [],
      archive: [],
      day: null,
      health: null,
    },
    fail(method, route, status, body) {
      failures.push({ method, route, status, body: body ?? { detail: `HTTP ${status}` } })
    },
    sent(method, route) {
      return api.calls.filter((c) => c.method === method && route.test(c.path))
    },
    fetch: vi.fn(),
  }

  const json = (status: number, body: unknown) =>
    new Response(body === undefined ? '' : JSON.stringify(body), { status, headers: { 'content-type': 'application/json' } })

  function route(c: Call): Response {
    for (const f of failures) if (f.method === c.method && f.route.test(c.path)) return json(f.status, f.body)
    if (api.token && c.auth !== `Bearer ${api.token}`) return json(401, { detail: 'Not authenticated' })
    const { db } = api
    const m = (re: RegExp) => re.exec(c.path)
    let hit: RegExpExecArray | null
    if (c.method === 'GET' && c.path === '/config') return db.config ? json(200, db.config) : json(404, { detail: 'Not Found' })
    if (c.method === 'GET' && c.path === '/pipelines') return json(200, { pipelines: db.pipelines, problems: [] })
    if (c.method === 'GET' && c.path === '/schedules') return json(200, { schedules: db.schedules })
    if (c.method === 'GET' && c.path === '/executions') {
      // As the manager answers: every filter, newest first (ties by id, descending), then the
      // rows after `before` (422 for an id it does not list).
      const states = (c.query.state ?? '').split(',').filter(Boolean)
      const triggers = (c.query.triggered_by ?? '').split(',').filter(Boolean)
      const since = c.query.since ? Date.parse(c.query.since) : null
      const created = (e: Row) => Date.parse(`${String(e.created_at)}Z`)
      const rows = db.executions
        .filter(
          (e) =>
            (!states.length || states.includes(String(e.state))) &&
            (!triggers.length || triggers.includes(String(e.triggered_by))) &&
            (!c.query.pipeline || e.pipeline_name === c.query.pipeline) &&
            (since === null || created(e) >= since),
        )
        .sort((a, b) => created(b) - created(a) || String(b.execution_id).localeCompare(String(a.execution_id)))
      let from = 0
      if (c.query.before) {
        from = rows.findIndex((e) => e.execution_id === c.query.before) + 1
        if (from === 0) return json(422, { detail: `before: no execution ${c.query.before}` })
      }
      return json(200, rows.slice(from, from + Number(c.query.limit ?? 50)))
    }
    if (c.method === 'GET' && (hit = m(/^\/executions\/([^/]+)\/stats$/))) {
      const e = db.executions.find((x) => x.execution_id === decodeURIComponent(hit![1]))
      if (!e) return json(404, { detail: 'Execution not found' })
      return json(200, db.stats.get(String(e.execution_id)) ?? stats(e))
    }
    if (c.method === 'GET' && (hit = m(/^\/executions\/([^/]+)\/jobs$/))) {
      const id = decodeURIComponent(hit[1])
      const all = db.jobs.get(id) ?? []
      const rows = c.query.state ? all.filter((j) => j.state === c.query.state) : all
      const offset = Number(c.query.offset ?? 0)
      return json(200, rows.slice(offset, offset + Number(c.query.limit ?? 50)))
    }
    if (c.method === 'GET' && (hit = m(/^\/executions\/([^/]+)\/errors$/))) return json(200, db.errors.get(decodeURIComponent(hit[1])) ?? [])
    if (c.method === 'GET' && c.path === '/system/health') return db.health ? json(200, db.health) : json(404, { detail: 'Not Found' })
    if (c.method === 'GET' && c.path === '/stats/overview')
      return db.day ? json(200, { since: c.query.since, hourly: db.day.hourly }) : json(404, { detail: 'Not Found' })
    if (c.method === 'GET' && c.path === '/stats/errors')
      return db.day ? json(200, { since: c.query.since, groups: db.day.groups }) : json(404, { detail: 'Not Found' })
    if (c.method === 'POST' && (hit = m(/^\/executions\/([^/]+)\/(cancel|pause|resume|retry-failed)$/))) {
      const e = db.executions.find((x) => x.execution_id === decodeURIComponent(hit![1]))
      if (!e) return json(404, { detail: 'Execution not found' })
      const action = hit[2]
      if (action === 'cancel') {
        if (['completed', 'failed', 'cancelled'].includes(String(e.state))) return json(409, { detail: `Execution is already ${String(e.state)}` })
        e.state = 'cancelled'
        e.completed_at = ago(0)
        return json(200, { execution: e, cancelled_jobs: 3 })
      }
      if (action === 'pause') {
        e.state = 'paused'
        return json(200, { execution: e })
      }
      if (action === 'resume') {
        e.state = 'running'
        return json(200, { execution: e })
      }
      const requeued = Number(e.jobs_failed ?? 0)
      e.state = 'running'
      e.jobs_failed = 0
      e.error_message = null
      return json(200, { execution_id: e.execution_id, requeued })
    }
    if (c.method === 'PATCH' && (hit = m(/^\/executions\/([^/]+)\/state$/))) {
      const e = db.executions.find((x) => x.execution_id === decodeURIComponent(hit![1]))
      if (!e) return json(404, { detail: 'Execution not found' })
      const b = c.body as Row
      e.state = b.state
      e.error_message = b.error_message
      return json(200, { execution: e })
    }
    if (c.method === 'POST' && (hit = m(/^\/pipelines\/(.+)\/run$/))) {
      const p = db.pipelines.find((x) => x.run_path === c.path)
      if (!p) return json(404, { detail: 'Not Found' })
      const id = `e-new-${String(db.executions.length).padStart(4, '0')}`
      db.executions.unshift(execution({ execution_id: id, pipeline_name: p.name, state: 'pending', total_jobs: 0, jobs_dispatched: 0, jobs_completed: 0, created_at: ago(0), mode: c.query.mode ?? null, plan_complete: false }))
      return json(202, { execution_id: id, mode: c.query.mode ?? 'distributed' })
    }
    if (c.method === 'POST' && (hit = m(/^\/schedules\/([^/]+)(?:\/([^/]+))?\/(pause|resume)$/))) {
      const [, p, s, action] = hit
      const rows = db.schedules.filter((x) => x.pipeline_name === decodeURIComponent(p) && (!s || x.schedule_name === decodeURIComponent(s)))
      if (!rows.length) return json(404, { detail: 'No such schedule' })
      const want = action === 'pause'
      const changed = rows.filter((x) => x.paused !== want)
      for (const x of changed) {
        x.paused = want
        x.paused_reason = want ? ((c.body as Row | null)?.reason ?? null) : null
        x.paused_at = want ? ago(0) : null
      }
      return json(200, { changed: changed.map((x) => x.schedule_name) })
    }
    if (c.method === 'GET' && c.path === '/dlq/jobs') return json(200, { jobs: db.dlq, total: db.dlq.length })
    if (c.method === 'GET' && c.path === '/archive/jobs') return json(200, { jobs: db.archive, total: db.archive.length })
    if (c.method === 'DELETE' && (hit = m(/^\/dlq\/jobs\/([^/]+)$/))) {
      const j = db.dlq.find((x) => String(x.id) === decodeURIComponent(hit![1]))
      if (!j || j.status !== 'pending') return json(400, { detail: 'Only a pending DLQ job can be cancelled' })
      j.status = 'cancelled'
      return json(200, { job: j })
    }
    if (c.method === 'POST' && (hit = m(/^\/dlq\/jobs\/([^/]+)\/dispatch$/))) {
      const j = db.dlq.find((x) => String(x.id) === decodeURIComponent(hit![1]))
      if (!j) return json(404, { detail: 'DLQ job not found' })
      j.status = 'completed'
      j.execution_id = 'e-dlq-0009'
      db.executions.unshift(execution({ execution_id: 'e-dlq-0009', pipeline_name: j.pipeline_name, state: 'pending', created_at: ago(0) }))
      return json(200, { execution_id: 'e-dlq-0009', execution_ids: ['e-dlq-0009'] })
    }
    if (c.method === 'POST' && c.path === '/dlq/schedule') {
      const b = c.body as Row
      if (!db.pipelines.some((p) => p.name === b.pipeline_name)) return json(404, { detail: `Pipeline '${String(b.pipeline_name)}' not found` })
      const row = { id: db.dlq.length + 100, pipeline_name: b.pipeline_name, status: 'pending', scheduled_at: ago(-Number(b.delay_minutes ?? 0)), created_at: ago(0), error_message: '', job_payload: b.job_payload, execution_id: null }
      db.dlq.push(row)
      return json(200, row)
    }
    return json(404, { detail: 'Not Found' })
  }

  api.fetch.mockImplementation(async (input: string | URL | Request, init?: RequestInit) => {
    const u = new URL(String(input), 'http://console.test')
    const headers = new Headers(init?.headers)
    const c: Call = {
      method: init?.method ?? 'GET',
      path: u.pathname,
      query: Object.fromEntries(u.searchParams),
      body: typeof init?.body === 'string' ? JSON.parse(init.body) : null,
      auth: headers.get('Authorization'),
    }
    api.calls.push(c)
    return route(c)
  })
  vi.stubGlobal('fetch', api.fetch)
  return api
}

/** `fetch` for a page with no API behind it: the static mock. */
export function noApi() {
  const f = vi.fn(async () => new Response('<!doctype html>', { status: 200, headers: { 'content-type': 'text/html' } }))
  vi.stubGlobal('fetch', f)
  return f
}
