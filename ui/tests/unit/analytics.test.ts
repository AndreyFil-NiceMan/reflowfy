import { beforeAll, describe, expect, it } from 'vitest'
import {
  dailyRuns,
  errorsExplorer,
  jobTrace,
  skipReasons,
  slowestSteps,
  syncStreams,
  systemUsage,
  traceIdOf,
} from '../../src/api/mockAnalytics'
import { EXECUTIONS, hash, jobAt, PIPELINES } from '../../src/api/mockData'
import { loadDemo } from '../../src/api/standIn'
import type { Job } from '../../src/api/types'
import { kibanaLogsUrl } from '../../src/lib/kibana'
import { rangeAllowed, RANGE_HOURS } from '../../src/lib/range'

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
  beforeAll(() => loadDemo())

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

  it('gives a reason for every record its steps skipped', () => {
    const total = (rows: { n: number }[]) => rows.reduce((a, r) => a + r.n, 0)
    for (const p of PIPELINES)
      expect(total(skipReasons(p, '7d').map((r) => ({ n: r.count })))).toBe(total(slowestSteps(p, '7d').map((r) => ({ n: r.skipped }))))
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
  it('has each process, the busy workers busier, seen just now', () => {
    const now = Date.parse('2026-12-22T10:00:00Z')
    const { processes = [], dlq_depth } = systemUsage(3, now)
    expect(processes).toHaveLength(10)
    const cpu = processes!.filter((p) => p.service === 'worker').map((p) => p.cpu_cores.at(-1)!.value!)
    expect(cpu.map((v) => v > 0.3)).toEqual([true, true, true, false, false, false])
    expect(processes!.every((p) => p.last_seen_at === '2026-12-22T09:59:55.000Z')).toBe(true)
    expect(dlq_depth).toHaveLength(60)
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

  it('has none for a job not finished, nor a fast, successful, unsampled one', () => {
    expect(jobTrace(job({ state: 'running' }), PIPELINES[0])).toMatchObject({ available: false, reason: 'the job has not finished' })
    const t = jobTrace(job({ job_id: idSampled(false), state: 'completed', duration_ms: 100 }), PIPELINES[0])
    expect(t).toMatchObject({ available: false, reason: "this job's trace was not kept (sampling)" })
  })

  it('has a failed job, its send marked with the error type', () => {
    const t = jobTrace(
      job({ job_id: idSampled(false), state: 'failed', error_type: 'PermanentDestinationError', duration_ms: 100 }),
      PIPELINES.find((p) => p.destination.type === 'api'),
    )
    const spans = t.spans!
    expect(t.traces).toEqual([{ trace_id: t.trace_id, error_type: 'PermanentDestinationError' }])
    expect(spans[0]).toMatchObject({ name: 'process_job', failed: true, parent_span_id: null })
    const send = spans.find((s) => s.name === 'destination.send')!
    expect(send.attributes['exception.type']).toBe('PermanentDestinationError')
    expect(spans.find((s) => s.name === 'send ApiDestination')?.parent_span_id).toBe(send.span_id)
  })

  it('has a slow job with its steps, retries, skips and dedup', () => {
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
    const named = (name: string) => t.spans!.find((s) => s.name === name)
    expect(named('transform enrich')?.attributes).toEqual({ mode: 'per_record', concurrency: '8', records_in: '10', records_out: '9', records_skipped: '1' })
    expect(named('transform enrich')?.events).toHaveLength(2)
    expect(named('dedup')?.attributes).toEqual({ records_deduplicated: '3' })
    expect(named('send KafkaDestination')).toBeDefined()
    expect(named('process_job')?.attributes.outcome).toBe('skipped')
  })

  it('has one job in ten, even without a pipeline', () => {
    const t = jobTrace(job({ job_id: idSampled(true), state: 'completed', duration_ms: null }, { steps: [], records_deduplicated: 0 }), undefined)
    expect(t.available).toBe(true)
    expect(t.spans!.some((s) => s.name === 'send ConsoleDestination')).toBe(true)
    expect(t.spans![0].duration_ms).toBeGreaterThanOrEqual(1_000)
  })
})

describe('Kibana links', () => {
  const read = (url: string) => {
    const [page, state] = url.split('?')
    const q = new URLSearchParams(state)
    return { page, g: q.get('_g'), a: q.get('_a') }
  }

  it('filters by execution and job together', () => {
    const { a } = read(kibanaLogsUrl('https://k', { job_id: 'j1', execution_id: 'e1' }, '2026-12-22T10:00:00Z', null))
    expect(a).toContain('execution_id:"e1" and job_id:"j1"')
  })

  it('filters by job over the time it ran, in the data view the dashboard ships', () => {
    const { page, g, a } = read(kibanaLogsUrl('https://k/s/ops/', { job_id: 'j1' }, '2026-12-22T10:00:00Z', '2026-12-22T10:10:00Z'))
    expect(page).toBe('https://k/s/ops/app/discover#/')
    expect(g).toBe("(time:(from:'2026-12-22T09:59:00.000Z',to:'2026-12-22T10:15:00.000Z'))")
    expect(a).toBe(`(index:'reflowfy-logs',query:(language:kuery,query:'job_id:"j1"'))`)
  })

  it('follows an execution still running up to now', () => {
    const { g, a } = read(kibanaLogsUrl('https://k', { execution_id: 'e1' }, '2026-12-22T10:00:00Z', null))
    expect(g).toContain('to:now')
    expect(a).toContain('execution_id:"e1"')
  })
})
