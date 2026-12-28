// The console's readers of /analytics/*: how a range becomes `from`, and how the answers are
// shaped into the rows the screens draw.
import { afterEach, describe, expect, it, vi } from 'vitest'
import { rangeAllowed } from '../../src/lib/range'
import * as historyRead from '../../src/api/history'
import { errorHistory, fakeApi, history } from './fakeApi'

const DAY = 86_400_000

afterEach(() => vi.unstubAllGlobals())

describe('a range', () => {
  it('starts hours back, never further than the history answers for', () => {
    const now = Date.parse('2026-12-20T12:00:00Z')
    expect(historyRead.since(24, 30, now)).toBe('2026-12-19T12:00:00.000Z')
    // 30 days asked of a deployment that keeps 7: a minute inside the limit.
    expect(now - Date.parse(historyRead.since(720, 7, now))).toBe(7 * DAY - 60_000)
    expect(now - Date.parse(historyRead.since(null, 30, now))).toBe(30 * DAY - 60_000)
  })

  it('is offered only when the deployment keeps that long', () => {
    expect(rangeAllowed('7d', true, 7)).toBe(true)
    expect(rangeAllowed('30d', true, 14)).toBe(false)
    expect(rangeAllowed('24h', true, 0)).toBe(true)
    expect(rangeAllowed('7d', false, 30)).toBe(false)
  })
})

describe('jobs over time', () => {
  it('has a row for every interval, zero where the API had no job', async () => {
    const api = fakeApi()
    const now = Date.parse('2026-12-20T12:30:00Z')
    api.db.history = history({
      points: {
        jobs: [
          { at: '2026-12-20T00:00:00.000Z', value: 8 },
          { at: '2026-12-18T00:00:00.000Z', value: 5 },
        ],
        failures: [{ at: '2026-12-18T00:00:00.000Z', value: null }],
      },
    })
    const rows = await historyRead.daily('orders_sync', '7d', 30, now)
    expect(rows.map((r) => r.at.slice(0, 10))).toEqual(['2026-12-13', '2026-12-14', '2026-12-15', '2026-12-16', '2026-12-17', '2026-12-18', '2026-12-19', '2026-12-20'])
    expect(rows.map((r) => r.jobs)).toEqual([0, 0, 0, 0, 0, 5, 0, 8])
    expect(rows.every((r) => r.failed === 0)).toBe(true)
    expect(api.sent('GET', /timeseries$/).map((c) => c.query.metric).sort()).toEqual(['failures', 'jobs'])
  })
})

describe('error types', () => {
  it('keeps a type with no sample job without a link, and its message blank when none was kept', async () => {
    const api = fakeApi()
    api.db.history = history({ errors: { orders_sync: [errorHistory({ sample_job_id: '', sample_message: null })] } })
    const [row] = await historyRead.pipelineErrors('orders_sync', '24h', 30)
    expect(row).toMatchObject({ sample: null, message: '', pipelines: ['orders_sync'], retried: true })
  })

  it('of failed jobs leave out a type that only retried attempts met', async () => {
    const api = fakeApi()
    const worked = errorHistory({ error_type: 'TimeoutError', failures: 6, failed_jobs: 0, sample_job_id: null, sample_execution_id: null })
    api.db.history = history({ errors: { orders_sync: [worked, errorHistory({ failures: 4, failed_jobs: 1 })] } })
    expect((await historyRead.pipelineErrors('orders_sync', '24h', 30)).map((r) => r.error_type)).toEqual(['DestinationError'])
    // The Errors page lists every failure, with no job to open where none is still failed.
    const [first, second] = await historyRead.errors('24h', 30, '')
    expect([first.error_type, second.error_type]).toEqual(['DestinationError', 'TimeoutError'])
    expect(second).toMatchObject({ failures: 6, failed_jobs: 0, sample: null })
  })

  it('are in the order of the jobs that failed, of one pipeline as of all', async () => {
    const api = fakeApi()
    const met = (error_type: string, failures: number, failed_jobs: number) => errorHistory({ error_type, failures, failed_jobs })
    // As the route answers: most failures first, retried attempts among them.
    api.db.history = history({ errors: { orders_sync: [met('TimeoutError', 90, 0), met('SourceError', 11, 1), met('OSError', 12, 1), met('KeyError', 9, 9)] } })
    const order = ['KeyError', 'OSError', 'SourceError', 'TimeoutError']
    for (const pipeline of ['orders_sync', '']) expect((await historyRead.errors('7d', 30, pipeline)).map((r) => r.error_type)).toEqual(order)
    expect((await historyRead.pipelineErrors('orders_sync', '7d', 30)).map((r) => r.error_type)).toEqual(order.slice(0, 3))
  })

  it('are a type once across pipelines, with when it failed and a count for each day', async () => {
    const api = fakeApi()
    const base = history()
    base.errors.enrich_users[0].first_seen = '2020-01-01T00:00:00.000Z'
    api.db.history = base
    const rows = await historyRead.errors('30d', 30, '')
    expect(rows.map((r) => [r.error_type, r.failed_jobs, r.failures, r.affected_runs])).toEqual([
      ['DestinationError', 6, 11, 3],
      ['KeyError', 1, 1, 1],
    ])
    expect(rows[0]).toMatchObject({ first_seen: '2020-01-01T00:00:00.000Z', pipelines: ['orders_sync', 'enrich_users'], series: [...Array(29).fill(0), 11] })
    expect(api.sent('GET', /^\/analytics\//)).toHaveLength(1)
  })
})
