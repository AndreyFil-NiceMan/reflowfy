import { describe, expect, it } from 'vitest'
import {
  dailyRuns,
  errorsExplorer,
  jobTrace,
  kibanaLogsUrl,
  rangeAllowed,
  RANGE_HOURS,
  slowestSteps,
  syncStreams,
  systemPods,
  traceIdOf,
} from '../../src/api/analytics'
import { EXECUTIONS, hash, jobAt, PIPELINES } from '../../src/api/mockData'
import type { Job } from '../../src/api/types'

const job = (over: Partial<Job> = {}, stats: Partial<Job['stats']> = {}): Job => {
  const base = jobAt(EXECUTIONS[1], 0)
  return { ...base, ...over, stats: { ...base.stats, ...stats } }
}

/** A job id the 1-in-10 sampler keeps, or does not. */
const idSampled = (kept: boolean) => {
  for (let i = 0; ; i++) if ((hash(`j-${i}`) % 10 === 0) === kept) return `j-${i}`
}

describe('history ranges', () => {
  it('allows only a day without ClickHouse', () => {
    expect(rangeAllowed('24h', false)).toBe(true)
    expect(rangeAllowed('7d', false)).toBe(false)
    expect(rangeAllowed('30d', true)).toBe(true)
    expect(RANGE_HOURS['7d']).toBe(168)
  })
})

describe('errorsExplorer', () => {
  it('groups failures by type, scales them by range and sorts the largest first', () => {
    for (const range of ['24h', '7d', '30d'] as const) {
      const rows = errorsExplorer(EXECUTIONS, range)
      expect(rows.length).toBeGreaterThan(0)
      expect(rows.map((r) => r.failed_jobs)).toEqual([...rows.map((r) => r.failed_jobs)].sort((a, b) => b - a))
      expect(rows[0].series.length).toBe(Math.max(7, RANGE_HOURS[range] / 24))
      for (const r of rows) {
        expect(r.failures).toBeGreaterThanOrEqual(r.failed_jobs)
        expect(r.sample).not.toBeNull()
      }
    }
    const perm = errorsExplorer(EXECUTIONS, '24h').find((r) => r.error_type === 'PermanentDestinationError')
    expect(perm?.retried).toBe(false)
    expect(perm?.failures).toBe(perm?.failed_jobs)
  })

  it('merges one type seen on several runs', () => {
    const e = EXECUTIONS[9]
    const twice = errorsExplorer([e, { ...e, execution_id: 'other-run' }], '24h')
    const once = errorsExplorer([e], '24h')
    expect(twice[0].failed_jobs).toBe(once[0].failed_jobs * 2)
    expect(twice[0].pipelines).toEqual([e.pipeline_name])
    expect(twice[0].affected_runs).toBe(2)
  })

  it('is empty with no failures', () => {
    expect(errorsExplorer([], '7d')).toEqual([])
  })
})

describe('pipeline history', () => {
  it('lists the slowest steps first, source and destination included', () => {
    for (const range of ['24h', '7d', '30d'] as const) {
      const rows = slowestSteps(PIPELINES[0], range)
      expect(rows).toHaveLength(PIPELINES[0].transformations.length + 2)
      expect(rows.map((r) => r.p95_ms)).toEqual([...rows.map((r) => r.p95_ms)].sort((a, b) => b - a))
      for (const r of rows) {
        expect(r.records_out).toBe(r.records_in - r.skipped)
        expect(r.p99_ms).toBeGreaterThanOrEqual(r.p50_ms)
      }
    }
  })

  it('counts runs per hour for a day and per day for longer', () => {
    expect(dailyRuns(PIPELINES[0], '24h')).toHaveLength(24)
    const week = dailyRuns(PIPELINES[0], '7d')
    expect(week).toHaveLength(7)
    expect(Date.parse(week[6].at) - Date.parse(week[5].at)).toBe(86_400_000)
    expect(dailyRuns(PIPELINES[0], '30d')).toHaveLength(30)
  })
})

describe('system', () => {
  it('lists every pod and marks the busy workers', () => {
    const pods = systemPods(3)
    expect(pods).toHaveLength(11)
    const workers = pods.filter((p) => p.service === 'worker')
    expect(workers.filter((w) => w.detail.startsWith('busy'))).toHaveLength(3)
    expect(workers[2].restarts).toBe(1)
    expect(systemPods(0).filter((p) => p.detail === 'idle')).toHaveLength(6)
  })

  it('reports sync lag from the last sync', () => {
    const s = syncStreams(1_000, 11_000)
    expect(s.map((x) => x.lag_s)).toEqual([10, 12, 10])
    expect(syncStreams(5_000, 5_000)[0].lag_s).toBe(1)
  })
})

describe('job traces', () => {
  it('has a stable 32-character trace id', () => {
    expect(traceIdOf('abc')).toMatch(/^[0-9a-f]{32}$/)
    expect(traceIdOf('abc')).toBe(traceIdOf('abc'))
  })

  it('drops a fast, successful, unsampled job', () => {
    const t = jobTrace(job({ job_id: idSampled(false), state: 'completed', duration_ms: 100 }), PIPELINES[0])
    expect(t).toMatchObject({ kept: false, reason: null, spans: [] })
  })

  it('keeps a failed job with its error on the send', () => {
    const t = jobTrace(
      job({ job_id: idSampled(false), state: 'failed', error_type: 'PermanentDestinationError', duration_ms: 2_000 }),
      PIPELINES.find((p) => p.destination.type === 'api'),
    )
    expect(t.reason).toBe('failed')
    expect(t.spans[0]).toMatchObject({ name: 'process_job', status: 'error', depth: 0 })
    const send = t.spans.find((s) => s.id === 'send')
    expect(send?.attrs).toBe('exception.type=PermanentDestinationError')
    expect(send?.events).toEqual(['record 14: HTTP 404 (not retried)'])
    expect(t.spans.find((s) => s.id === 'send-1')?.name).toBe('send ApiDestination')
  })

  it('keeps a slow job and shows its steps, retries, skips and dedup', () => {
    const t = jobTrace(
      job(
        { job_id: idSampled(false), state: 'completed', duration_ms: 12_000 },
        {
          records_deduplicated: 3,
          skip_reason: 'nothing new',
          step_retries: { enrich: 2 },
          steps: [
            { name: 'enrich', mode: 'per_record', records_in: 10, records_out: 9, duration_ms: 40, concurrency: 8, skip_reasons: { bad: 1 } },
            { name: 'maybe', mode: 'skipped', records_in: 9, records_out: 9, duration_ms: 1, concurrency: null, skip_reasons: {} },
          ],
        },
      ),
      PIPELINES.find((p) => p.destination.type === 'kafka'),
    )
    expect(t.reason).toBe('slow')
    const enrich = t.spans.find((s) => s.name === 'transform enrich')
    expect(enrich?.attrs).toBe('mode=per_record concurrency=8 in=10 out=9 skipped=1')
    expect(enrich?.events).toEqual(['retry ×2 TimeoutError'])
    expect(t.spans.find((s) => s.name === 'transform maybe')?.status).toBe('skipped')
    expect(t.spans.some((s) => s.name === 'dedup')).toBe(true)
    expect(t.spans.find((s) => s.id === 'send-1')?.name).toBe('send KafkaDestination')
    expect(t.spans[0].attrs).toContain('outcome=skipped')
  })

  it('keeps one job in ten, even without a pipeline', () => {
    const t = jobTrace(job({ job_id: idSampled(true), state: 'completed', duration_ms: null }, { steps: [], records_deduplicated: 0 }), undefined)
    expect(t.reason).toBe('sampled')
    expect(t.spans.find((s) => s.id === 'send-1')).toMatchObject({ name: 'send ConsoleDestination', attrs: '' })
    expect(t.spans[0].duration_ms).toBeGreaterThanOrEqual(1_000)
  })
})

describe('Kibana links', () => {
  it('filters by job, else by execution', () => {
    expect(kibanaLogsUrl({ job_id: 'j1' })).toContain(encodeURIComponent('job_id:"j1"'))
    expect(kibanaLogsUrl({ execution_id: 'e1' })).toContain(encodeURIComponent('execution_id:"e1"'))
  })
})
