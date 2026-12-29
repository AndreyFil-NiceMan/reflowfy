// The store: the mock stand-in for the manager (no API behind the page), and the live store that
// polls the API and calls the real routes. Each test loads the store fresh.
import { EVERY_JOB, type JobFilters } from '../../src/api/jobQuery'
import { act, renderHook, waitFor } from '@testing-library/react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { url } from '../../src/api/client'
import { mockExecutionPage, mockRunCounts } from '../../src/api/demo'
import { EVERY_RUN, executionQuery, type ExecutionFilters } from '../../src/api/executionQuery'
import { ago, archivedRow, dlqRow, errorGroup, execution, fakeApi, history, historyJob, historyStatus, jobRow, noApi, purgedRun, type FakeApi } from './fakeApi'

const NO_OPTIONS = { rate_limit: null, record_rate_limit: null, reason: null }

type Store = typeof import('../../src/api/store')
type Mock = typeof import('../../src/api/mockData')
type State = import('../../src/api/store').State

let stops: (() => void)[] = []

async function load(): Promise<{ store: Store; mock: Mock; state: () => State }> {
  vi.resetModules()
  const loaded = await import('../../src/api/store')
  // Stopped after the test: the timer of the demo or of the polls would run on without a page.
  const start = () => {
    const stop = loaded.start()
    stops.push(stop)
    return stop
  }
  const store = { ...loaded, start }
  const mock = await import('../../src/api/mockData')
  const hook = renderHook(() => store.useStore((s) => s))
  return { store, mock, state: () => hook.result.current }
}

/** The store started against no API: the mock. */
async function mockStore() {
  noApi()
  const loaded = await load()
  loaded.store.start()
  await waitFor(() => expect(loaded.state().source).toBe('mock'))
  return loaded
}

/** The store started against the fake API, first poll done. */
async function liveStore(api: FakeApi = fakeApi()) {
  const loaded = await load()
  const stop = loaded.store.start()
  await waitFor(() => expect(loaded.state().source).toBe('live'))
  await waitFor(() => expect(loaded.state().executions.length).toBeGreaterThan(0))
  await waitFor(() => expect(loaded.state().pipelines.length).toBeGreaterThan(0))
  return { ...loaded, api, stop }
}

const byState = (mock: Mock, state: string, pipeline?: string) =>
  mock.EXECUTIONS.find((e) => e.state === state && (!pipeline || e.pipeline_name === pipeline))!

afterEach(() => {
  stops.forEach((stop) => stop())
  stops = []
  vi.useRealTimers()
  vi.unstubAllGlobals()
})

const FAILED_JOBS: JobFilters = { ...EVERY_JOB, states: ['failed'] }

describe('choosing the data', () => {
  it('uses the mock when /config is not the API', async () => {
    const { state, store } = await mockStore()
    expect(state()).toMatchObject({ source: 'mock', config: null, level: 'telemetry' })
    expect(state().executions.length).toBeGreaterThan(20)
    // A second start does nothing.
    expect(store.start()()).toBeUndefined()
  })

  it('invents nothing while the API does not answer or fails, and goes live once it does', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true })
    const api = fakeApi()
    const answer = globalThis.fetch
    vi.stubGlobal('fetch', vi.fn(async () => Promise.reject(new TypeError('down'))))
    const { state, store } = await load()
    expect(state()).toMatchObject({ source: 'probing', executions: [], pipelines: [], loaded: false })
    store.start()
    await waitFor(() => expect(state().poll_error).toBe('The API did not answer.'))

    vi.stubGlobal('fetch', answer)
    const heal = api.fail('GET', /^\/config$/, 503, { detail: 'starting' })
    await act(async () => vi.advanceTimersByTimeAsync(3100))
    await waitFor(() => expect(state().poll_error).toBe('starting'))
    expect(state()).toMatchObject({ source: 'probing', executions: [], loaded: false })

    heal()
    await act(async () => vi.advanceTimersByTimeAsync(3100))
    await waitFor(() => expect(state()).toMatchObject({ source: 'live', loaded: true, poll_error: null }))
  })

  it('uses the mock when the server has no such route', async () => {
    const api = fakeApi()
    api.fail('GET', /^\/config$/, 404)
    const { state, store } = await load()
    store.start()
    await waitFor(() => expect(state()).toMatchObject({ source: 'mock', loaded: true }))
  })

  it('has not loaded until the catalog came too, asks sooner for it, and keeps saying why', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true })
    const api = fakeApi()
    const heal = api.fail('GET', /^\/pipelines$/, 502, { error: 'no manager' })
    const { state, store } = await load()
    store.start()
    await waitFor(() => expect(state().executions).toHaveLength(3))
    // The runs answered; the catalog's failure still stands.
    await waitFor(() => expect(state()).toMatchObject({ loaded: false, poll_error: 'no manager' }))
    heal()
    await act(async () => vi.advanceTimersByTimeAsync(3100))
    await waitFor(() => expect(state()).toMatchObject({ loaded: true, poll_error: null }))
  })

  it('goes live when /config answers, and polls the API', async () => {
    const { state, api } = await liveStore()

    expect(state()).toMatchObject({ source: 'live', level: 'live', config: { version: '9.9.9', auth: false }, poll_error: null })
    expect(state().executions.map((e) => e.execution_id)).toEqual(['e-run-0001', 'e-done-0002', 'e-old-0003'])
    expect(state().pipelines.map((p) => p.name)).toEqual(['orders_sync', 'enrich_users'])
    expect(state().schedules).toHaveLength(1)
    expect(state().dlq).toHaveLength(1)
    expect(api.sent('GET', /^\/archive\/jobs$/)).toHaveLength(1)
  })

  it('goes live on a 401 too: the API wants a token', async () => {
    const api = fakeApi({ token: 'secret' })
    const { state, store } = await load()
    store.start()
    await waitFor(() => expect(state().source).toBe('live'))
    expect(state().executions).toEqual([])
    expect(api.sent('GET', /^\/config$/)[0].auth).toBeNull()
  })

  it('reloads once signed in', async () => {
    const api = fakeApi({ token: 'secret' })
    const { state, store } = await load()
    store.start()
    await waitFor(() => expect(state().source).toBe('live'))
    sessionStorage.setItem('reflowfy.token', 'secret')

    store.reloadLive()

    await waitFor(() => expect(state().config?.version).toBe('9.9.9'))
    await waitFor(() => expect(state().executions).toHaveLength(3))
    expect(api.sent('GET', /^\/executions$/).at(-1)?.auth).toBe('Bearer secret')
  })

  it('does not reload the mock', async () => {
    const { store } = await mockStore()
    const f = vi.mocked(fetch)
    const before = f.mock.calls.length
    store.reloadLive()
    expect(f.mock.calls.length).toBe(before)
  })

  it('keeps showing the last data while a poll fails, and says why', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true })
    const api = fakeApi()
    const { state } = await liveStore(api)
    api.fail('GET', /^\/executions$/, 502, { error: 'Executions are unavailable' })

    await act(async () => vi.advanceTimersByTimeAsync(3100))

    await waitFor(() => expect(state().poll_error).toBe('Executions are unavailable'))
    expect(state().executions).toHaveLength(3)
  })

  it('polls the catalog every 15 s and stops when the page goes', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true })
    const { api, stop } = await liveStore()
    const pipelines = () => api.sent('GET', /^\/pipelines$/).length
    const first = pipelines()

    await act(async () => vi.advanceTimersByTimeAsync(15_100))
    expect(pipelines()).toBe(first + 1)

    stop()
    await act(async () => vi.advanceTimersByTimeAsync(30_000))
    expect(pipelines()).toBe(first + 1)
  })

  it('has the pipelines and the version of a restarted API with the next poll, where there are no live updates', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true })
    const { api, state } = await liveStore()
    api.db.config = { ...api.db.config!, version: '10.0.0' }
    api.db.problems = ['pipelines/broken.py: SyntaxError']
    await act(async () => vi.advanceTimersByTimeAsync(15_100))
    await waitFor(() => expect(state().problems).toEqual(['pipelines/broken.py: SyntaxError']))
    expect(state().config?.version).toBe('10.0.0')
  })

  it('does not poll a hidden tab', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true })
    const { api } = await liveStore()
    const lists = () => api.sent('GET', /^\/executions$/).length
    const first = lists()
    Object.defineProperty(document, 'hidden', { configurable: true, value: true })

    await act(async () => vi.advanceTimersByTimeAsync(16_000))

    Object.defineProperty(document, 'hidden', { configurable: true, value: false })
    expect(lists()).toBe(first)
  })
})

describe('the mock stand-in', () => {
  it('cancels a run: the jobs not started are cancelled, a finished one is refused', async () => {
    const { store, mock, state } = await mockStore()
    const e = byState(mock, 'running', 'returns_backfill')
    const waiting = e.jobs.pending + e.jobs.dispatched

    await act(async () => expect(await store.cancelExecution(e.execution_id)).toEqual({ jobs_cancelled: waiting }))

    const after = state().executions.find((x) => x.execution_id === e.execution_id)!
    expect(after).toMatchObject({ state: 'cancelled', error_message: 'Cancelled by operator' })
    expect(after.jobs).toMatchObject({ pending: 0, dispatched: 0 })
    await expect(store.cancelExecution(e.execution_id)).rejects.toThrow('already cancelled (409)')
    await expect(store.cancelExecution('nope')).rejects.toThrow("Execution 'nope' not found")
  })

  it('pauses a running run and resumes a paused one, refusing the others', async () => {
    const { store, mock, state } = await mockStore()
    const run = byState(mock, 'running')
    const done = byState(mock, 'completed')

    await act(async () => store.pauseExecution(run.execution_id))
    expect(state().executions.find((x) => x.execution_id === run.execution_id)?.state).toBe('paused')
    await act(async () => store.resumeExecution(run.execution_id))
    expect(state().executions.find((x) => x.execution_id === run.execution_id)?.state).toBe('running')

    await expect(store.pauseExecution(done.execution_id)).rejects.toThrow('Cannot pause a completed execution')
    await expect(store.resumeExecution(done.execution_id)).rejects.toThrow('Cannot resume a completed execution')
  })

  it('changes the limits of a run that is going on, and only those given', async () => {
    const { store, mock, state } = await mockStore()
    const run = byState(mock, 'running')
    await act(async () => store.changeLimits(run.execution_id, { rate_limit: 42 }))
    expect(state().executions.find((x) => x.execution_id === run.execution_id)).toMatchObject({ rate_limit: 42, record_rate_limit: run.record_rate_limit })
    await expect(store.changeLimits(byState(mock, 'completed').execution_id, { rate_limit: 1 })).rejects.toThrow('already completed (409)')
  })

  it('retries failed jobs, all or those of one error type', async () => {
    const { store, mock, state } = await mockStore()
    const failed = byState(mock, 'failed', 'customer_sync')
    const groups = mock.errorsFor(failed)

    await act(async () => {
      const r = await store.retryFailed(failed.execution_id, groups[0].retry_type)
      expect(r.requeued).toBe(groups[0].count)
    })
    const after = state().executions.find((x) => x.execution_id === failed.execution_id)!
    expect(after).toMatchObject({ state: 'running', error_message: null, completed_at: null, hooks: null })
    expect(after.jobs.failed).toBe(failed.jobs.failed - groups[0].count)

    await expect(store.retryFailed(failed.execution_id, 'no such error at all')).rejects.toThrow('No failed jobs match')
    await expect(store.retryFailed(byState(mock, 'paused').execution_id)).rejects.toThrow('resume it first (409)')
    await act(async () => expect((await store.retryFailed(byState(mock, 'failed', 'fx_rates_ingest').execution_id)).requeued).toBe(12))
  })

  it('runs the records that were set aside again', async () => {
    const { store, mock, state } = await mockStore()
    const run = mock.EXECUTIONS.find((e) => e.records_failed > 0)!
    const listed = store.failedRecordsOf(run)
    expect(listed).toHaveLength(run.records_failed)

    await act(async () => expect(await store.retryFailedRecords(run.execution_id)).toEqual({ requeued: run.records_failed, left: 0 }))
    const after = state().executions.find((x) => x.execution_id === run.execution_id)!
    expect(after).toMatchObject({ state: 'running', records_failed: 0, total_jobs: run.total_jobs + new Set(listed.map((r) => r.job_id)).size })
    await expect(store.retryFailedRecords(run.execution_id)).rejects.toThrow('No failed records are waiting')
    await expect(store.retryFailedRecords(byState(mock, 'paused').execution_id)).rejects.toThrow('resume it first (409)')
  })

  it('force-fails an open run with a message, or a default one', async () => {
    const { store, mock, state } = await mockStore()
    const a = mock.EXECUTIONS.filter((e) => e.state === 'running')[0]
    const b = mock.EXECUTIONS.filter((e) => e.state === 'running')[1]

    await act(async () => {
      await store.forceFail(a.execution_id, 'stuck')
      await store.forceFail(b.execution_id, '')
    })

    const find = (id: string) => state().executions.find((x) => x.execution_id === id)!
    expect(find(a.execution_id)).toMatchObject({ state: 'failed', error_message: 'stuck' })
    expect(find(b.execution_id).error_message).toBe('Force-failed by operator')
    await expect(store.forceFail(a.execution_id, '')).rejects.toThrow('already failed')
  })

  it('runs a pipeline: a pull run plans its jobs, a push run one per records_per_job', async () => {
    const { store, state } = await mockStore()

    let pull = ''
    let push = ''
    await act(async () => {
      pull = await store.runPipeline('orders_to_kafka', { since: '2026-12-01' }, { mode: 'local', rate_limit: 30, record_rate_limit: 0, reason: 'replay' })
      push = await store.runPipeline('order_enrichment', { records: Array.from({ length: 250 }, (_, i) => ({ id: i })) }, { mode: 'distributed', ...NO_OPTIONS })
    })

    const find = (id: string) => state().executions.find((x) => x.execution_id === id)!
    expect(find(pull)).toMatchObject({ state: 'pending', mode: 'local', rate_limit: 30, record_rate_limit: 0, reason: 'replay', triggered_by: 'api' })
    expect(find(pull).total_jobs).toBeGreaterThan(100)
    expect(find(push).runtime_params).toEqual({ records: { count: 250 } })
    expect(state().executions[0].execution_id).toBe(push)
    await expect(store.runPipeline('nope', {}, { mode: 'local', ...NO_OPTIONS })).rejects.toThrow("Pipeline 'nope' not found (404)")
  })

  it('pauses and resumes schedules, counting only those that changed', async () => {
    const { store, state } = await mockStore()

    await act(async () => expect(await store.pauseSchedules('customer_sync', null, 'CRM down')).toBe(1))
    expect(state().schedules.filter((s) => s.pipeline_name === 'customer_sync').every((s) => s.paused)).toBe(true)
    expect(state().schedules.find((s) => s.schedule_name === 'eu_hourly')?.paused_reason).toBe('CRM down')
    expect(state().pipelines.find((p) => p.name === 'customer_sync')?.schedules.every((s) => s.paused)).toBe(true)

    await act(async () => expect(await store.resumeSchedules('customer_sync', 'us_hourly')).toBe(1))
    const us = state().schedules.find((s) => s.schedule_name === 'us_hourly')!
    expect(us).toMatchObject({ paused: false, paused_reason: null, paused_at: null })
    expect(Date.parse(us.next_run_at)).toBeGreaterThan(Date.now())
    await act(async () => expect(await store.resumeSchedules('customer_sync', 'us_hourly')).toBe(0))
    await act(async () => expect(await store.pauseSchedules('customer_sync', 'eu_hourly', '')).toBe(0))
  })

  it('cancels, dispatches and schedules DLQ jobs', async () => {
    const { store, mock, state } = await mockStore()
    const [first, second] = mock.DLQ

    await act(async () => store.cancelDlq(first.job_id))
    expect(state().dlq.some((d) => d.job_id === first.job_id)).toBe(false)
    expect(state().archive[0]).toMatchObject({ job_id: first.job_id, outcome: 'cancelled' })
    await expect(store.cancelDlq(first.job_id)).rejects.toThrow('Only a pending DLQ job can be cancelled (400)')

    let id = ''
    await act(async () => {
      id = await store.dispatchDlq(second.job_id)
    })
    expect(state().executions.find((x) => x.execution_id === id)).toMatchObject({ triggered_by: 'dlq', pipeline_name: second.pipeline_name, reason: second.reason })
    expect(state().archive[0]).toMatchObject({ job_id: second.job_id, outcome: 'completed', execution_id: id })
    await expect(store.dispatchDlq(second.job_id)).rejects.toThrow('Only a pending DLQ job can be dispatched')

    const at = new Date(Date.now() + 3_600_000).toISOString()
    await act(async () => store.scheduleDlq('fx_rates_ingest', { day: 'x' }, at, { rate_limit: 5, record_rate_limit: null, reason: 'upstream late' }))
    expect(state().dlq.at(-1)).toMatchObject({ pipeline_name: 'fx_rates_ingest', scheduled_for: at, reason: 'upstream late', rate_limit: 5, record_rate_limit: null, job_payload: { day: 'x' } })
    await expect(store.scheduleDlq('nope', {}, at, NO_OPTIONS)).rejects.toThrow("Pipeline 'nope' not found (404)")
  })

  it('moves runs forward every 2 s while the tab is visible', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true })
    const { state, mock } = await mockStore()
    const run = byState(mock, 'running', 'customer_sync')
    const pending = byState(mock, 'pending')
    const done = () => {
      const e = state().executions.find((x) => x.execution_id === run.execution_id)!
      return e.jobs.completed + e.jobs.failed
    }
    const before = done()

    await act(async () => vi.advanceTimersByTimeAsync(2_100 * 30))

    expect(done()).toBeGreaterThan(before)
    expect(state().executions.find((x) => x.execution_id === pending.execution_id)?.state).not.toBe('pending')
    Object.defineProperty(document, 'hidden', { configurable: true, value: true })
    const frozen = done()
    await act(async () => vi.advanceTimersByTimeAsync(10_000))
    Object.defineProperty(document, 'hidden', { configurable: true, value: false })
    expect(done()).toBe(frozen)
  })

  it('runs a small run to its end, failed when a job failed', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true })
    const { store, state } = await mockStore()
    let id = ''
    await act(async () => {
      id = await store.runPipeline('contact_dedup', { records: [{ id: 1 }] }, { mode: 'local', ...NO_OPTIONS })
    })

    await act(async () => vi.advanceTimersByTimeAsync(2_100 * 60))

    const e = state().executions.find((x) => x.execution_id === id)!
    expect(e.state).toBe('completed')
    expect(e.completed_at).not.toBeNull()
  })

  it('sets the data level and the sync time', async () => {
    const { store, state } = await mockStore()
    act(() => store.setLevel('history'))
    expect(state().level).toBe('history')
    const before = state().synced_at
    await new Promise((r) => setTimeout(r, 5))
    act(() => store.markSynced())
    expect(state().synced_at).toBeGreaterThan(before)
  })

  it('names the services of the mock data', async () => {
    const { store } = await mockStore()
    expect(store.services(null).map((s) => s.name)).toEqual(['API', 'Manager', 'Workers', 'Kafka', 'Postgres'])
  })

  it('finds a job by id among the derived ones', async () => {
    const { store, mock } = await mockStore()
    const e = byState(mock, 'running', 'order_enrichment')
    const j = mock.jobAt(e, 3)
    expect(store.mockFindJob(e, j.job_id)?.job_id).toBe(j.job_id)
    expect(store.mockFindJob(e, 'nope')).toBeNull()
  })

  it('says why an action failed', async () => {
    const { store } = await mockStore()
    expect(store.failure(new store.ActionError('Refused'))).toBe('Refused')
    expect(store.failure(new Error('x'))).toContain('not known whether this was done')
  })
})

describe('the live store', () => {
  it('sends each execution action to the API and refreshes', async () => {
    const { store, api, state } = await liveStore()

    await act(async () => store.pauseExecution('e-run-0001'))
    await waitFor(() => expect(state().executions[0].state).toBe('paused'))
    await act(async () => store.resumeExecution('e-run-0001'))
    await act(async () => expect(await store.cancelExecution('e-run-0001')).toEqual({ jobs_cancelled: 3 }))
    await waitFor(() => expect(state().executions[0].state).toBe('cancelled'))
    await act(async () => expect(await store.retryFailed('e-done-0002', 'DestinationError')).toEqual({ execution_id: 'e-done-0002', requeued: 2 }))
    await act(async () => store.forceFail('e-old-0003', 'stuck'))

    expect(api.calls.filter((c) => c.method !== 'GET').map((c) => `${c.method} ${c.path}`)).toEqual([
      'POST /executions/e-run-0001/pause',
      'POST /executions/e-run-0001/resume',
      'POST /executions/e-run-0001/cancel',
      'POST /executions/e-done-0002/retry-failed',
      'PATCH /executions/e-old-0003/state',
    ])
  })

  it('turns a refusal into the message the screens show, with its status', async () => {
    const { store, api } = await liveStore()
    api.db.executions[1].state = 'completed'

    await expect(store.cancelExecution('e-done-0002')).rejects.toThrow('Execution is already completed (409)')
    await expect(store.pauseExecution('nope')).rejects.toThrow('Execution not found (404)')
    api.fail('POST', /resume$/, 502, {})
    await expect(store.resumeExecution('e-run-0001')).rejects.toThrow('The manager is unavailable (502)')
    vi.mocked(fetch).mockRejectedValueOnce(new TypeError('offline'))
    await expect(store.pauseExecution('e-run-0001')).rejects.toThrow('not known whether this was done')
  })

  it('keeps the last 24 hours it read while the manager is down, but not once their page is left', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true })
    const api = fakeApi()
    api.db.day = { groups: [errorGroup({ count: 3 })] }
    const { store, state } = await liveStore(api)
    const page = renderHook(() => store.useDay('', true))
    await waitFor(() => expect(state().day).not.toBeNull())
    const back = api.fail('GET', /^\/stats\//, 502, {})
    await act(async () => vi.advanceTimersByTimeAsync(15_100))
    await waitFor(() => expect(state().day_error).toBe('The manager is unavailable'))
    expect(state().day?.errors).toMatchObject([{ count: 3 }])
    // The rest of the console was read, so it is not said to be down.
    expect(state().poll_error).toBeNull()
    back()
    await act(async () => vi.advanceTimersByTimeAsync(15_100))
    await waitFor(() => expect(state().day_error).toBeNull())
    // Opened again hours later it would be the last 24 hours of then.
    page.unmount()
    expect(state()).toMatchObject({ day: null, day_of: null })
  })

  it('reads the last 24 hours only while a page shows them', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true })
    const { store, api } = await liveStore()
    const asked = () => api.sent('GET', /^\/stats\/errors$/).length
    await act(async () => vi.advanceTimersByTimeAsync(16_000))
    expect(asked()).toBe(0)
    const page = renderHook(({ shown }) => store.useDay('', shown), { initialProps: { shown: true } })
    expect(asked()).toBe(1)
    await act(async () => vi.advanceTimersByTimeAsync(15_100))
    expect(asked()).toBe(2)
    // With the history on the same page shows that.
    page.rerender({ shown: false })
    await act(async () => vi.advanceTimersByTimeAsync(16_000))
    expect(asked()).toBe(2)
    page.unmount()
  })

  it('counts the failed runs of the last hours, however many runs are newer', async () => {
    const api = fakeApi()
    api.db.executions = [
      ...Array.from({ length: 230 }, (_, i) => execution({ execution_id: `e-busy-${i}`, pipeline_name: 'busy', state: 'completed', created_at: ago(i / 10) })),
      execution({ execution_id: 'e-daily', state: 'failed', created_at: ago(180), completed_at: ago(170) }),
      execution({ execution_id: 'e-before', state: 'failed', created_at: ago(400), completed_at: ago(390) }),
    ]
    const { store, state } = await liveStore(api)
    expect(state().executions.some((e) => e.execution_id === 'e-daily')).toBe(false)
    await waitFor(() => expect(store.failedRecently(state())).toBe(1))
    // Retried since, says the list: no failed run any more.
    const retried = { ...state().executions[0], execution_id: 'e-daily', state: 'running' as const }
    expect(store.failedRecently({ ...state(), executions: [retried] })).toBe(0)
    expect(store.failedRecently({ ...state(), failed_recently: [], executions: [{ ...retried, state: 'failed' }] })).toBe(1)
  })

  it('says so when a retry matched no failed job', async () => {
    const { store, api } = await liveStore()
    api.db.executions[1].jobs_failed = 0
    await expect(store.retryFailed('e-done-0002', 'x')).rejects.toThrow('No failed jobs match')
  })

  it('runs a pipeline through its run route and lists the new run', async () => {
    const { store, api, state } = await liveStore()
    let id = ''
    await act(async () => {
      id = await store.runPipeline('orders_sync', { region: 'eu' }, { mode: 'local', ...NO_OPTIONS })
    })
    expect(id).toMatch(/^e-new-/)
    await waitFor(() => expect(state().executions[0].execution_id).toBe(id))
    expect(api.sent('POST', /\/run$/)[0].query).toEqual({ mode: 'local', region: 'eu' })
    await expect(store.runPipeline('nope', {}, { mode: 'local', ...NO_OPTIONS })).rejects.toThrow("Pipeline 'nope' not found (404)")
  })

  it('pauses and resumes schedules and DLQ jobs through the API', async () => {
    const { store, api, state } = await liveStore()

    await act(async () => expect(await store.pauseSchedules('orders_sync', null, 'freeze')).toBe(1))
    await waitFor(() => expect(state().schedules[0]).toMatchObject({ paused: true, paused_reason: 'freeze' }))
    await act(async () => expect(await store.resumeSchedules('orders_sync', 'nightly')).toBe(1))

    await act(async () => expect(await store.dispatchDlq('7')).toBe('e-dlq-0009'))
    await waitFor(() => expect(state().executions.find((e) => e.execution_id === 'e-dlq-0009')?.triggered_by).toBe('dlq'))
    expect(state().dlq).toEqual([])
    expect(state().archive[0]).toMatchObject({ job_id: '7', outcome: 'completed', execution_id: 'e-dlq-0009' })

    api.db.dlq.push(dlqRow({ id: 8, scheduled_at: '2026-12-01T10:00:00', created_at: '2026-12-01T09:00:00' }))
    await act(async () => store.cancelDlq('8'))
    await waitFor(() => expect(state().archive.find((a) => a.job_id === '8')?.outcome).toBe('cancelled'))

    await act(async () => store.scheduleDlq('orders_sync', { region: 'us' }, new Date(Date.now() + 60_000).toISOString(), { rate_limit: null, record_rate_limit: 90, reason: 'late' }))
    expect(api.sent('POST', /\/dlq\/schedule$/)[0].body).toMatchObject({ pipeline_name: 'orders_sync', job_payload: { region: 'us' }, record_rate_limit: 90, reason: 'late' })
    await waitFor(() => expect(state().dlq[0]).toMatchObject({ rate_limit: null, record_rate_limit: 90, reason: 'late' }))
  })

  it('has done an action when the API says so, however long the lists take after it', async () => {
    const { store, state } = await liveStore()
    const real = vi.mocked(fetch).getMockImplementation()!
    vi.mocked(fetch).mockImplementation((url, init) => ((init?.method ?? 'GET') === 'GET' ? new Promise(() => {}) : real(url, init)))
    expect(await store.runPipeline('orders_sync', { region: 'eu' }, { mode: 'local', ...NO_OPTIONS })).toMatch(/^e-new-/)
    await act(async () => expect(await store.pauseSchedules('orders_sync', null, 'freeze')).toBe(1))
    // The answer holds the schedule as it is now, so its button offers the right thing at once.
    const paused = { schedule_name: 'nightly', paused: true, paused_reason: 'freeze', last_state: state().schedules[0].last_state }
    expect(state().schedules[0]).toMatchObject(paused)
    expect(state().pipelines.find((p) => p.name === 'orders_sync')?.schedules[0]).toMatchObject(paused)
    await act(async () => expect(await store.resumeSchedules('orders_sync', 'nightly')).toBe(1))
    expect(state().schedules[0].paused).toBe(false)
    expect(await store.dispatchDlq('7')).toBe('e-dlq-0009')
  })

  it('says so when a dispatched DLQ job started no run', async () => {
    const { store, api } = await liveStore()
    api.fail('POST', /dispatch$/, 200, { execution_id: null, execution_ids: [] })
    await expect(store.dispatchDlq('7')).rejects.toThrow('The DLQ job started no run')
  })

  it('lists failed archive jobs beside the finished DLQ ones, newest first', async () => {
    const api = fakeApi()
    api.db.archive.push(archivedRow({ id: 3, archived_at: '2026-12-01T08:00:00', error_message: 'gone' }))
    api.db.dlq.push(dlqRow({ id: 4, status: 'cancelled', scheduled_at: '2026-12-01T09:00:00', created_at: '2026-12-01T08:00:00' }))
    const { state } = await liveStore(api)
    expect(state().archive.map((a) => [a.job_id, a.outcome])).toEqual([
      ['4', 'cancelled'],
      ['3', 'failed'],
    ])
  })

  it('says the API and the manager answer until the health is read', async () => {
    const { store } = await liveStore()
    expect(store.services(null)).toEqual([
      { name: 'API', status: 'ok', detail: 'reflowfy-api 9.9.9' },
      { name: 'Manager', status: 'ok', detail: 'answering through the API' },
    ])
  })

  it('shows the manager down while polls fail', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true })
    const api = fakeApi()
    const { store, state } = await liveStore(api)
    api.fail('GET', /^\/executions$/, 502, { error: 'Executions are unavailable' })
    await act(async () => vi.advanceTimersByTimeAsync(3100))
    await waitFor(() => expect(state().poll_error).not.toBeNull())

    expect(store.services(state().health)).toEqual([
      { name: 'API', status: 'degraded', detail: 'reflowfy-api 9.9.9' },
      { name: 'Manager', status: 'down', detail: 'Executions are unavailable' },
    ])
  })

  it('names no error type of a run until /errors answers, nor when it cannot', async () => {
    const api = fakeApi()
    const { store, state } = await liveStore(api)
    const failed = state().executions.find((e) => e.execution_id === 'e-done-0002')!
    const heal = api.fail('GET', /\/e-done-0002\/errors$/, 502)
    const unread = renderHook(() => store.useErrors(failed))
    await waitFor(() => expect(api.sent('GET', /\/e-done-0002\/errors$/)).toHaveLength(1))
    await act(async () => {})
    expect(unread.result.current).toEqual([])
    unread.unmount()
    heal()

    const seen: number[] = []
    const hook = renderHook(() => {
      const groups = store.useErrors(failed)
      seen.push(groups.length)
      return groups
    })
    await waitFor(() => expect(hook.result.current[0]).toMatchObject({ error_type: 'DestinationError', count: 2 }))
    expect(seen[0]).toBe(0)
    expect(renderHook(() => store.useErrors(undefined)).result.current).toEqual([])
  })

  it('reads the error types of a purged run from the history, when it holds each of its failures', async () => {
    const api = fakeApi()
    const run = execution({ execution_id: 'e-hist-1', state: 'failed', jobs_failed: 3, error_message: '3 of 30 jobs failed; see /executions/e-hist-1/errors' })
    api.db.purged = [run]
    const job = (job_id: string, error_type: string | null, min: number) =>
      historyJob({ job_id, outcome: 'failed', error_type, error_message: `${error_type}: of ${job_id}`, completed_at: `${ago(min)}Z` })
    const kept = purgedRun()
    // The job `a` failed twice: a retry gave it another error.
    const failures = [job('a', 'KeyError', 1), job('b', 'TimeoutError', 2), job('c', 'TimeoutError', 3), job('a', 'ValueError', 9)]
    kept.jobs = [historyJob({ job_id: 'ok' }), ...failures]
    api.db.history = history({ runs: { 'e-hist-1': kept } })
    const { store, state } = await liveStore(api)
    await waitFor(() => expect(state().history).not.toBeNull())
    const live = await import('../../src/api/live')
    const e = live.toExecution(run, undefined, new Set(), new Set())
    const types = async (failed: number) => {
      const reads = api.sent('GET', /^\/analytics\/executions\/e-hist-1\/jobs$/).length
      const hook = renderHook(() => store.useErrors({ ...e, jobs: { ...e.jobs, failed } }))
      await waitFor(() => expect(api.sent('GET', /^\/analytics\/executions\/e-hist-1\/jobs$/)).toHaveLength(reads + 1))
      await act(async () => {})
      return hook
    }
    const known = await types(3)
    await waitFor(() =>
      expect(known.result.current).toEqual([
        expect.objectContaining({ error_type: 'TimeoutError', count: 2, message: 'of b', sample_job_id: 'b' }),
        expect.objectContaining({ error_type: 'KeyError', count: 1, message: 'of a', sample_job_id: 'a' }),
      ]),
    )
    expect(api.sent('GET', /^\/analytics\/executions\/e-hist-1\/jobs$/)[0].query).toEqual({ outcome: 'failed', limit: '200' })
    // Only two of them failed in the end, and the history does not say which.
    expect((await types(2)).result.current).toEqual([])
    // More than one page of them.
    kept.jobs = Array.from({ length: 201 }, (_, i) => job(`j-${i}`, 'KeyError', i))
    expect((await types(200)).result.current).toEqual([])
  })

  it('shows the newest error groups of a run that goes on failing, one request at a time', async () => {
    const api = fakeApi()
    const { store, state } = await liveStore(api)
    vi.useFakeTimers()
    const run = state().executions.find((e) => e.execution_id === 'e-done-0002')!
    // Each answer is what the manager counted when it was asked; the first comes last.
    let count = 1
    let open = 0
    let most = 0
    let n = 0
    const answer = api.answer
    api.fetch.mockImplementation(async (...args: Parameters<typeof answer>) => {
      if (!/\/e-done-0002\/errors\?/.test(String(args[0]))) return answer(...args)
      api.db.errors.set('e-done-0002', [errorGroup({ count })])
      const slow = n++ === 0
      most = Math.max(most, ++open)
      const got = await answer(...args)
      await new Promise((done) => setTimeout(done, slow ? 6_000 : 100))
      open -= 1
      return got
    })
    const pass = (ms: number) => act(() => vi.advanceTimersByTimeAsync(ms))
    const failing = (failed: number) => ({ e: { ...run, jobs: { ...run.jobs, failed } } })
    const hook = renderHook(({ e }) => store.useErrorGroups(e), { initialProps: failing(1) })
    for (count = 2; count <= 4; count++) {
      await pass(1_000)
      hook.rerender(failing(count))
    }
    count = 4
    await pass(12_000)
    expect(hook.result.current.groups).toMatchObject([{ count: 4 }])
    expect([most, n]).toEqual([1, 2])
  })

  it('reads the error groups again when as many jobs failed anew, and keeps them when it cannot', async () => {
    const api = fakeApi()
    const { store, state } = await liveStore(api)
    vi.useFakeTimers()
    const pass = (ms: number) => act(() => vi.advanceTimersByTimeAsync(ms))
    const run = state().executions.find((e) => e.execution_id === 'e-done-0002')!
    const hook = renderHook(({ e }) => store.useErrorGroups(e), { initialProps: { e: run } })
    await pass(100)
    expect(hook.result.current.groups).toMatchObject([{ error_type: 'DestinationError' }])

    api.db.errors.set('e-done-0002', [errorGroup({ error_type: 'KeyError', count: 2 })])
    hook.rerender({ e: { ...run, completed_at: new Date().toISOString() } })
    await pass(5_000)
    expect(hook.result.current.groups).toMatchObject([{ error_type: 'KeyError' }])

    api.fail('GET', /\/e-done-0002\/errors$/, 502)
    hook.rerender({ e: { ...run, completed_at: null } })
    await pass(10_000)
    expect(api.sent('GET', /\/e-done-0002\/errors$/)).toHaveLength(3)
    expect(hook.result.current).toMatchObject({ groups: [{ error_type: 'KeyError' }], failed: false })
  })

  it('pages an execution\'s jobs from the API, again when the counts move', async () => {
    const api = fakeApi()
    api.db.jobs.set('e-run-0001', [
      jobRow({ job_id: 'j1' }),
      jobRow({ job_id: 'j2', state: 'failed', error_message: 'KeyError: x' }),
    ])
    const { store, state } = await liveStore(api)
    const e = state().executions[0]

    const hook = renderHook(({ filter }) => store.useJobs(e, filter, 0, 25), { initialProps: { filter: EVERY_JOB } })
    expect(hook.result.current.loading).toBe(true)
    await waitFor(() => expect(hook.result.current.jobs.map((j) => j.job_id)).toEqual(['j1', 'j2']))
    expect(hook.result.current).toMatchObject({ total: 10, loading: false })

    hook.rerender({ filter: FAILED_JOBS })
    await waitFor(() => expect(hook.result.current.jobs.map((j) => j.job_id)).toEqual(['j2']))
    expect(api.sent('GET', /\/jobs$/).at(-1)?.query.state).toBe('failed')

    api.fail('GET', /\/jobs$/, 502)
    hook.rerender({ filter: EVERY_JOB })
    await waitFor(() => expect(hook.result.current).toMatchObject({ jobs: [], loading: false }))
  })

  it('derives the jobs on the mock', async () => {
    const { store, mock } = await mockStore()
    const e = byState(mock, 'failed', 'customer_sync')
    const all = renderHook(() => store.useJobs(e, EVERY_JOB, 10, 5)).result.current
    expect(all).toMatchObject({ total: e.total_jobs, loading: false })
    expect(all.jobs).toHaveLength(5)
    const failed = renderHook(() => store.useJobs(e, FAILED_JOBS, 0, 3)).result.current
    expect(failed.jobs.every((j) => j.state === 'failed')).toBe(true)
    const empty = { ...e, total_jobs: 0 }
    expect(renderHook(() => store.useJobs(empty, EVERY_JOB, 0, 5)).result.current.jobs).toEqual([])
    expect(renderHook(() => store.useJobs(undefined, EVERY_JOB, 0, 5)).result.current).toMatchObject({ jobs: [], total: 0 })
  })

  it('filters, sorts and counts the jobs of the mock as the manager does', async () => {
    const { store, mock } = await mockStore()
    const e = byState(mock, 'failed', 'customer_sync')
    const ask = (f: Partial<JobFilters>, limit = 5000) => renderHook(() => store.useJobs(e, { ...EVERY_JOB, ...f }, 0, limit)).result.current
    const types = ask({}).errorTypes!
    const [type] = Object.keys(types)
    expect(Object.values(types).reduce((a, b) => a + b, 0)).toBe(e.jobs.failed)
    const failed = ask({ errors: [type] })
    expect(failed.total).toBe(types[type])
    expect(failed.jobs).toHaveLength(types[type])
    expect(failed.states).toEqual({ failed: types[type] })
    const [first] = failed.jobs
    expect(ask({ job: first.job_id.slice(0, 8).toUpperCase() }).jobs.map((j) => j.job_id)).toEqual([first.job_id])
    expect(new Set(ask({ job: '2' }).jobs.filter((j) => !j.job_id.startsWith('2')).map((j) => j.batch_number))).toEqual(new Set([2]))
    const took = ask({ sort: 'duration', order: 'desc' }).jobs.map((j) => j.duration_ms ?? 0)
    expect(took).toEqual([...took].sort((a, b) => b - a))
    const read = ask({ sort: 'records' }).jobs.map((j) => j.stats.records_fetched || Infinity)
    expect(read).toEqual([...read].sort((a, b) => a - b))
    expect(ask({ order: 'desc' }).jobs.map((j) => j.job_id)).toEqual(ask({}).jobs.map((j) => j.job_id).reverse())
  })

  it('reads a list that looks at every job again at most each 5 s while the run goes on', async () => {
    const api = fakeApi()
    api.db.jobs.set('e-run-0001', [jobRow({ job_id: 'j1', stats: { duration_seconds: 2 } }), jobRow({ job_id: 'j2', stats: { duration_seconds: 9 } })])
    const { store, state } = await liveStore(api)
    const e = state().executions[0]
    const slowest: JobFilters = { ...EVERY_JOB, sort: 'duration', order: 'desc' }
    const hook = renderHook(({ done }) => store.useJobs({ ...e, jobs: { ...e.jobs, completed: done } }, slowest, 0, 25), { initialProps: { done: 1 } })
    await waitFor(() => expect(hook.result.current.jobs.map((j) => j.job_id)).toEqual(['j2', 'j1']))
    const reads = () => api.sent('GET', /\/jobs$/).length
    const before = reads()
    vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'Date'] })
    try {
      hook.rerender({ done: 2 })
      hook.rerender({ done: 3 })
      await vi.advanceTimersByTimeAsync(3000)
      expect(reads()).toBe(before)
      await vi.advanceTimersByTimeAsync(2500)
      expect(reads()).toBe(before + 1)
      await vi.advanceTimersByTimeAsync(20_000)
      expect(reads()).toBe(before + 1)
    } finally {
      vi.useRealTimers()
    }
  })

  it('watches an open execution: /stats every 2 s, one older than the list too, and 404s', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true })
    const api = fakeApi()
    const { store, state } = await liveStore(api)

    const open = renderHook(() => store.useWatchExecution('e-run-0001'))
    await waitFor(() => expect(open.result.current).toBe('ready'))
    await waitFor(() => expect(state().executions[0].jobs.running).toBe(2))
    const calls = () => api.sent('GET', /e-run-0001\/stats$/).length
    const first = calls()
    await act(async () => vi.advanceTimersByTimeAsync(2100))
    expect(calls()).toBeGreaterThan(first)
    open.unmount()

    // An execution older than the page keeps its place after the next poll.
    api.db.executions.push({ ...api.db.executions[2], execution_id: 'e-far-0004' })
    api.db.executions.pop()
    api.db.executions.push({ ...api.db.executions[0], execution_id: 'e-far-0004', state: 'completed' })
    const far = renderHook(() => store.useWatchExecution('e-far-0004'))
    // It is listed beyond the page the fake answers with, so it comes from /stats.
    await waitFor(() => expect(far.result.current).toBe('ready'))

    const gone = renderHook(() => store.useWatchExecution('e-none'))
    expect(gone.result.current).toBe('loading')
    await waitFor(() => expect(gone.result.current).toBe('missing'))
  })

  it('keeps an execution opened by id when the list does not have it', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true })
    const api = fakeApi()
    const { store, state } = await liveStore(api)
    const hidden = { ...api.db.executions[2], execution_id: 'e-hidden' }
    api.db.executions.push(hidden)
    api.fail('GET', /^\/executions$/, 200, api.db.executions.slice(0, 3))

    const w = renderHook(() => store.useWatchExecution('e-hidden'))
    await waitFor(() => expect(w.result.current).toBe('ready'))
    await act(async () => vi.advanceTimersByTimeAsync(3100))

    expect(state().executions.map((e) => e.execution_id)).toContain('e-hidden')
  })

  it('reads the watch state on the mock: ready when the run exists', async () => {
    const { store, mock } = await mockStore()
    expect(renderHook(() => store.useWatchExecution(mock.EXECUTIONS[0].execution_id)).result.current).toBe('ready')
    expect(renderHook(() => store.useWatchExecution('nope')).result.current).toBe('missing')
  })

  it('reads the watch state as loading while probing', async () => {
    noApi()
    const { store } = await load()
    expect(renderHook(() => store.useWatchExecution('x')).result.current).toBe('loading')
  })
})

describe('module state', () => {
  beforeEach(() => vi.useRealTimers())
  it('notifies the components that read it, and stops when they go', async () => {
    const { store } = await mockStore()
    const seen: number[] = []
    const hook = renderHook(() => {
      const n = store.useStore((s) => s.version)
      seen.push(n)
      return n
    })
    act(() => store.setLevel('live'))
    hook.unmount()
    act(() => store.setLevel('history'))
    expect(new Set(seen).size).toBe(2)
  })
})

describe('the Executions list query', () => {
  const NOW = Date.parse('2026-12-20T12:00:00Z')

  it('sends the filters as the manager reads them, and a repeated one for each pipeline', async () => {
    expect(executionQuery(EVERY_RUN, 16, NOW)).toEqual({ state: null, pipeline: [], triggered_by: null, jobs: null, id: null, since: null, cursor: null, sort: 'created_at', order: 'desc', limit: 16 })
    const asked = executionQuery({ states: ['pending', 'failed'], pipelines: ['p', 'q r'], triggers: ['dlq'], jobs: ['failed', 'none'], id: 'e', hours: 6, sort: 'jobs', order: 'asc', before: 'e1' }, 16, NOW)
    expect(asked).toEqual({
      state: 'pending,failed',
      pipeline: ['p', 'q r'],
      triggered_by: 'dlq',
      jobs: 'failed,none',
      id: 'e',
      since: '2026-12-20T06:00:00.000Z',
      sort: 'jobs',
      order: 'asc',
      cursor: 'e1',
      limit: 16,
    })
    expect(url('/executions', { pipeline: asked.pipeline, state: null })).toBe('/executions?pipeline=p&pipeline=q+r')
  })

  it('sorts and counts the mock as the manager does', async () => {
    const { mock } = await load()
    const run = (id: string, over: object) => ({ ...mock.EXECUTIONS[0], execution_id: id, state: 'completed' as const, created_at: '2026-12-20T10:00:00.000Z', started_at: '2026-12-20T10:00:00.000Z', completed_at: '2026-12-20T10:01:00.000Z', triggered_by: 'api' as const, ...over })
    const none = { ...mock.EXECUTIONS[0].jobs, failed: 0 }
    const runs = [
      run('a', { pipeline_name: 'x', total_jobs: 3, records_out: 1, jobs: none }),
      run('b', { pipeline_name: 'y', total_jobs: 0, records_out: 5, jobs: none, completed_at: null }),
      run('sched-x-c0ffee00', { pipeline_name: 'x', state: 'failed', total_jobs: 9, records_out: 2, jobs: { ...none, failed: 1 }, triggered_by: null }),
    ]
    const ids = (over: Partial<ExecutionFilters>) => mockExecutionPage(runs, { ...EVERY_RUN, ...over }, 10, NOW).map((e) => e.execution_id[0])
    expect(ids({ sort: 'jobs' })).toEqual(['s', 'a', 'b'])
    expect(ids({ sort: 'jobs', order: 'asc' })).toEqual(['b', 'a', 's'])
    expect(ids({ sort: 'records_out' })).toEqual(['b', 's', 'a'])
    expect(ids({ sort: 'duration' })).toEqual(['b', 's', 'a'])
    expect(ids({ sort: 'pipeline', order: 'asc' })).toEqual(['a', 's', 'b'])
    expect(ids({ id: 'C0FF' })).toEqual(['s'])
    expect(ids({ jobs: ['some'] })).toEqual(['s', 'a'])
    expect(mockRunCounts(runs, { ...EVERY_RUN, jobs: ['failed', 'none'], pipelines: ['x'] }, NOW)).toEqual({
      total: 1,
      pipelines: { x: 1, y: 1 },
      states: { failed: 1 },
      triggers: {},
      jobs: { failed: 1, none: 0, some: 2 },
    })
  })

  it('pages the mock as the manager does: newest first, ties by id, after the cursor', async () => {
    const { mock } = await load()
    const at = '2026-12-20T10:00:00.000Z'
    const runs = ['a', 'c', 'b'].map((id) => ({ ...mock.EXECUTIONS[0], execution_id: id, created_at: at }))
    const page = (before: string | null) => mockExecutionPage(runs, { ...EVERY_RUN, before }, 10, Date.parse(at)).map((e) => e.execution_id)
    expect(page(null)).toEqual(['c', 'b', 'a'])
    expect(page('c')).toEqual(['b', 'a'])
    // The run it goes on from may have left the list meanwhile.
    const left = ['a', 'd', 'c', 'b'].map((id) => ({ ...runs[0], execution_id: id, state: id === 'c' ? ('running' as const) : ('failed' as const) }))
    expect(mockExecutionPage(left, { ...EVERY_RUN, states: ['failed'], before: 'c' }, 10, Date.parse(at)).map((e) => e.execution_id)).toEqual(['b', 'a'])
  })
})

describe('the deployment\'s level', () => {
  it('is history when /analytics/status answers, telemetry when it says so, live when it is off', async () => {
    const api = fakeApi()
    api.db.history = history()
    const { state, store, stop } = await liveStore(api)
    await waitFor(() => expect(state().level).toBe('history'))
    expect(state().history?.max_range_days).toBe(30)
    // "synced": the furthest any stream is behind (4 s), counted back from the poll.
    expect(Date.now() - state().synced_at).toBeGreaterThanOrEqual(4000)
    expect(Date.now() - state().synced_at).toBeLessThan(9000)

    api.db.history = history({ status: historyStatus({ telemetry: true }) })
    store.reloadLive()
    await waitFor(() => expect(state().level).toBe('telemetry'))

    // A status that cannot be read leaves the level as it was; analytics turned off ends it.
    api.fail('GET', /^\/analytics\/status$/, 503)
    store.reloadLive()
    await waitFor(() => expect(api.sent('GET', /^\/analytics\/status$/).length).toBeGreaterThanOrEqual(3))
    expect(state().level).toBe('telemetry')
    stop()
  })

  it('stays live only when analytics is off', async () => {
    const { state, store, api, stop } = await liveStore()
    await waitFor(() => expect(api.sent('GET', /^\/analytics\/status$/)).toHaveLength(1))
    expect(state()).toMatchObject({ level: 'live', history: null })
    // Off is the deployment's setting: the next poll does not ask (and log a 404) again.
    store.reloadLive()
    await waitFor(() => expect(api.sent('GET', /^\/system\/health$/).length).toBeGreaterThanOrEqual(2))
    expect(api.sent('GET', /^\/analytics\/status$/)).toHaveLength(1)
    stop()
  })
})

describe('a page that is left', () => {
  it('runs no demo after it, starts again when opened again, and then stops its ticker', async () => {
    noApi()
    const { store, state } = await load()
    const intervals = vi.spyOn(window, 'setInterval')
    store.start()()
    await new Promise((done) => setTimeout(done, 20))
    expect(intervals).not.toHaveBeenCalled() // the answer came after the page was left

    const cleared = vi.spyOn(window, 'clearInterval')
    const stop = store.start()
    await waitFor(() => expect(state().source).toBe('mock'))
    const ticker = intervals.mock.results[intervals.mock.calls.findIndex(([, ms]) => ms === 2000)].value
    expect(cleared).not.toHaveBeenCalledWith(ticker)
    stop()
    expect(cleared).toHaveBeenCalledWith(ticker)
    vi.restoreAllMocks()
  })
})
