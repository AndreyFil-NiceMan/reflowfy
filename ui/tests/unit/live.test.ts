// The live mappers: what the API answers, read into the console's types. Fields the backend
// does not keep stay null or zero, never invented.
import { afterEach, describe, expect, it, vi } from 'vitest'
import { EVERY_JOB, jobsQuery } from '../../src/api/jobQuery'
import * as live from '../../src/api/live'
import { parse, stringify, TypedNumber } from '../../src/lib/exactJson'
import type { Execution, Pipeline } from '../../src/api/types'
import { jobCount, noJobs } from '../../src/lib/noJobs'
import { PIPELINE, PUSH_PIPELINE, SCHEDULE, archivedRow, dlqRow, errorGroup, execution, fakeApi, jobRow, listedPipeline, stats, systemHealth } from './fakeApi'

afterEach(() => vi.unstubAllGlobals())

const none = new Set<string>()

describe('toPipeline', () => {
  it('reads every field the API lists', () => {
    const sched = live.toSchedule(SCHEDULE, [])
    const p = live.toPipeline(PIPELINE, [sched, { ...sched, pipeline_name: 'other' }])

    expect(p).toMatchObject({
      name: 'orders_sync',
      folder: 'sales',
      kind: 'pull',
      description: 'Orders from the shop database to Kafka',
      rate_limit: 120,
      enable_duplicate_records: false,
      dedup_key: 'order_id',
      job_retry: { max_retries: 2, backoff_seconds: 30, multiplier: 2, max_backoff_seconds: 600 },
      records_per_job: null,
      end_hooks: ['on_execution_complete', 'on_execution_failed'],
      run_path: '/pipelines/sales/orders_sync/run',
      // Settings that are not text (params) stay out of the summary; credentials come masked.
      source: { type: 'SqlSource', summary: 'SqlSource · connection_url=*** query=SELECT * FROM orders id_column=id' },
      destination: { type: 'KafkaDestination', summary: 'KafkaDestination · define_destination' },
    })
    // `steps` says how each runs; a whole-batch sync step reads as batch.
    expect(p.transformations).toEqual([
      { name: 'add_tax', mode: 'batch' },
      { name: 'stamp', mode: 'per_record' },
    ])
    expect(p.parameters[0]).toEqual({ name: 'region', type: 'str', required: true, description: 'Region code', default: undefined, choices: ['eu', 'us'] })
    expect(p.parameters[1]).toMatchObject({ name: 'limit', type: 'int', required: false, default: 100, choices: undefined })
    expect(p.parameters.slice(2).map((x) => x.type)).toEqual(['list', 'dict'])
    expect(p.schedules.map((s) => s.pipeline_name)).toEqual(['orders_sync'])
  })

  it('files a root pipeline under pipelines/ and fills what is missing', () => {
    const p = live.toPipeline(PUSH_PIPELINE, [])
    expect(p).toMatchObject({ folder: 'pipelines', kind: 'push', records_per_job: 50, job_retry: null, dedup_key: null, rate_limit: null, end_hooks: [] })
    // An API from before `steps`/`source`/`destination`: the names, and placeholders for the ends.
    expect(live.toPipeline({ ...PUSH_PIPELINE, steps: null, source: null, destination: null, transformations: ['a'] }, [])).toMatchObject({
      transformations: [{ name: 'a', mode: 'batch' }],
      source: { type: 'source', summary: 'Source · set when the run plans' },
      destination: { type: 'destination', summary: 'Destination · chosen per job' },
    })
    expect(live.toPipeline(listedPipeline({ name: 'q', steps: [{ name: 's', mode: 'async' }, { name: 't', mode: 'per_record' }], source: { type: 'list' } }), [])).toMatchObject({
      transformations: [{ name: 's', mode: 'async' }, { name: 't', mode: 'per_record' }],
      source: { type: 'list', summary: 'list' },
    })
    // `records` has its own box on the run form, so it is not one of the parameters.
    expect(p.parameters.map((x) => [x.name, x.type])).toEqual([['ratio', 'float']])
    // A pull pipeline's `records` is an ordinary parameter, and a type the console does not know is kept.
    const pull = live.toPipeline(listedPipeline({ name: 'z', parameters: [{ name: 'records', type: 'array', required: false }, { name: 'when', type: 'date', required: false }] }), [])
    expect(pull.parameters.map((x) => [x.name, x.type])).toEqual([['records', 'list'], ['when', 'date']])

    const bare = live.toPipeline(listedPipeline({ name: 'x' }), [])
    expect(bare).toMatchObject({ folder: 'pipelines', run_path: '/pipelines/x/run', enable_duplicate_records: true, transformations: [], parameters: [] })
  })
})

describe('toSchedule', () => {
  it('reads times as UTC and takes the last state from the execution when the row has none', () => {
    const e = { execution_id: 'e1', state: 'failed' } as Execution
    const s = live.toSchedule({ ...SCHEDULE, last_execution_id: 'e1', paused: true, paused_reason: 'maintenance', paused_at: '2026-12-01T10:00:00' }, [e])

    expect(s).toMatchObject({
      pipeline_name: 'orders_sync',
      schedule_name: 'nightly',
      cron: '0 2 * * *',
      timezone: 'UTC', // an older manager names none
      enabled: true,
      paused: true,
      paused_reason: 'maintenance',
      paused_at: '2026-12-01T10:00:00Z',
      last_execution_id: 'e1',
      last_state: 'failed',
      params: { region: 'eu' },
    })
    expect(s.next_run_at.endsWith('Z')).toBe(true)
    expect(s.upcoming_runs).toHaveLength(3)
    expect(s.upcoming_runs!.every((t) => t.endsWith('Z'))).toBe(true)
  })

  it('prefers the state the row carries, keeps an offset as it is, and knows a disabled one', () => {
    const s = live.toSchedule({ ...SCHEDULE, enabled: false, last_execution_id: 'gone', last_execution_state: 'completed', next_run_at: '2026-12-01T10:00:00+02:00' }, [])
    expect(s).toMatchObject({ enabled: false, last_state: 'completed', next_run_at: '2026-12-01T10:00:00+02:00' })
    expect(live.toSchedule({ ...SCHEDULE, next_run_at: null, runtime_params: null, upcoming_runs: undefined }, [])).toMatchObject({
      next_run_at: '',
      last_state: null,
      params: {},
      upcoming_runs: [],
    })
  })
})

describe('toExecution', () => {
  it('reads a row of the list: mode, records and the jobs still to run', () => {
    const e = live.toExecution(execution(), undefined, none, none)

    expect(e).toMatchObject({
      execution_id: 'e-run-0001',
      pipeline_name: 'orders_sync',
      state: 'running',
      mode: 'distributed',
      triggered_by: null,
      plan_complete: true,
      total_jobs: 10,
      records_known: true,
      records_in: 400,
      records_out: 390,
      records_skipped: 10,
      records_deduplicated: 0,
      in_flight: 0,
      depth: 0,
      hooks: null,
      started_at: null,
    })
    expect(e.jobs).toEqual({ pending: 6, dispatched: 0, running: 0, completed: 4, failed: 0, deduplicated: 0, cancelled: 0 })
    expect(e.created_at.endsWith('Z')).toBe(true)
    expect(e).toMatchObject({ rate_history: [], stats_read: false })
  })

  it('reads when the run started, and none for a row that has not', () => {
    const at = (started_at: string | null | undefined) => live.toExecution(execution({ started_at }), undefined, none, none).started_at
    expect(at('2026-12-01T10:00:05')).toBe('2026-12-01T10:00:05Z')
    expect(at(null)).toBeNull()
    expect(at(undefined)).toBeNull()
  })

  it('knows the records of an execution from before the rollup are not known', () => {
    const e = live.toExecution(execution({ records_in: null, records_out: null, mode: 'weird' }), undefined, none, none)
    expect(e).toMatchObject({ records_known: false, records_in: 0, mode: null })
  })

  it('keeps the failed records and the reason of a run listed from the history', () => {
    const row = { execution_id: 'e1', pipeline_name: 'orders_sync', state: 'completed' as const, source: 'history' as const, created_at: '2026-12-01T10:00:00Z' }
    const read = (over: object) => live.fromHistory({ ...row, ...over }, undefined, none, none)
    expect(read({ records_failed: 2, reason: 'Month end' })).toMatchObject({ records_failed: 2, reason: 'Month end' })
    // Gone from Postgres: the history has neither.
    expect(read({})).toMatchObject({ records_failed: 0, reason: null })
  })

  it('says how a run started: a parent, a schedule, the DLQ', () => {
    const at = (over: Record<string, unknown>, s = none, d = none) => live.toExecution(execution(over), undefined, s, d).triggered_by
    expect(at({ parent_execution_id: 'p' })).toBe('pipeline_start')
    expect(at({}, new Set(['e-run-0001']))).toBe('schedule')
    expect(at({}, none, new Set(['e-run-0001']))).toBe('dlq')
  })

  it('takes what started a run from the row when it says, over any guess', () => {
    const at = (over: Record<string, unknown>, s = none) => live.toExecution(execution(over), undefined, s, none).triggered_by
    expect(at({ triggered_by: 'run_pipeline', parent_execution_id: 'p' })).toBe('run_pipeline')
    expect(at({ triggered_by: 'api' }, new Set(['e-run-0001']))).toBe('api')
  })

  it('keeps the cancelled jobs of a run that failed, which a list row does not count', () => {
    const row = execution({ state: 'failed', total_jobs: 60, jobs_completed: 5 })
    const read = live.withStats(live.toExecution(row, undefined, none, none), stats(row, { jobs_pending: 0, jobs_running: 0, jobs_cancelled: 55 }))
    expect(live.toExecution(row, read, none, none).jobs.cancelled).toBe(55)
  })

  it.each(['cancelled', 'failed'] as const)('keeps the running jobs that /stats counted of a run that is %s, until a row says they ended', (state) => {
    const row = execution({ state, total_jobs: 100, jobs_completed: 40 })
    const read = live.withStats(live.toExecution(row, undefined, none, none), stats(row, { jobs_pending: 0, jobs_running: 6, jobs_cancelled: 54 }))
    const same = live.toExecution(row, read, none, none, true)
    expect(same).toMatchObject({ in_flight: 6, jobs: { running: 6, cancelled: 54, pending: 0 } })
    const later = live.toExecution({ ...row, jobs_completed: 43, jobs_failed: 1 }, same, none, none, true)
    expect(later.jobs).toMatchObject({ running: 2, cancelled: 54 })
    expect(live.toExecution({ ...row, jobs_completed: 45, jobs_failed: 1 }, later, none, none, true).jobs).toMatchObject({ running: 0, cancelled: 54 })
  })

  it('does not take the jobs still being cancelled for running ones', () => {
    const row = execution({ state: 'cancelled', total_jobs: 100, jobs_completed: 40 })
    const read = live.withStats(live.toExecution(row, undefined, none, none), stats(row, { jobs_pending: 30, jobs_running: 6, jobs_cancelled: 24 }))
    expect(live.toExecution(row, read, none, none, true).jobs).toMatchObject({ pending: 0, running: 6, cancelled: 54 })
  })

  it('does not say that jobs still run from what was read before the run ended', () => {
    const open = execution({ total_jobs: 100, jobs_completed: 40 })
    const read = live.withStats(live.toExecution(open, undefined, none, none), stats(open, { jobs_pending: 54, jobs_running: 6 }))
    expect(live.toExecution({ ...open, state: 'cancelled' }, read, none, none, true).jobs).toMatchObject({ running: 0, cancelled: 60 })
  })

  it('leaves the cancelled jobs cancelled when the failed ones are retried', () => {
    const row = execution({ state: 'cancelled', total_jobs: 100, jobs_completed: 40, jobs_failed: 5 })
    const read = live.withStats(live.toExecution(row, undefined, none, none), stats(row, { jobs_pending: 0, jobs_running: 0, jobs_cancelled: 55 }))
    expect(live.toExecution({ ...row, state: 'running', jobs_failed: 0 }, read, none, none).jobs).toMatchObject({ pending: 5, cancelled: 55 })
  })

  it('counts the jobs a cancelled run never started as cancelled', () => {
    const e = live.toExecution(execution({ state: 'cancelled', total_jobs: 10, jobs_completed: 4 }), undefined, none, none)
    expect(e.jobs).toMatchObject({ pending: 0, cancelled: 6 })
    const ended = live.toExecution(execution({ state: 'completed', total_jobs: 0, jobs_completed: 0, plan_complete: undefined }), undefined, none, none)
    expect(ended.plan_complete).toBe(true)
    const planning = live.toExecution(execution({ state: 'pending', total_jobs: 0, jobs_completed: 0, plan_complete: undefined }), undefined, none, none)
    expect(planning.plan_complete).toBe(false)
    // A history row that failed with no job counted ended while planning.
    const failed = live.toExecution(execution({ state: 'failed', total_jobs: 0, jobs_completed: 0, plan_complete: undefined }), undefined, none, none)
    expect(failed.plan_complete).toBe(false)
  })

  it('counts a deduplicated job once: the row has it among the completed ones too', () => {
    const row = execution({ total_jobs: 10, jobs_completed: 7, deduplicated_jobs: 3, jobs_failed: 1 })
    expect(live.toExecution(row, undefined, none, none).jobs).toMatchObject({ completed: 4, deduplicated: 3, failed: 1, pending: 2 })
  })

  it('keeps the split /stats gave, as far as jobs are left', () => {
    const first = live.withStats(live.toExecution(execution(), undefined, none, none), stats(execution()))
    const same = live.toExecution(execution(), first, none, none)
    expect(first.jobs).toMatchObject({ running: 2, dispatched: 0 })
    expect(same.jobs).toEqual({ ...first.jobs, pending: 4 })
    const moved = live.toExecution(execution({ jobs_completed: 7 }), first, none, none)
    expect(moved.jobs.completed).toBe(7)
    expect(moved.checkpoints_total).toBe(2)
    expect(moved.in_flight).toBe(2)
    const last = live.toExecution(execution({ jobs_completed: 9 }), first, none, none)
    expect(last.jobs).toMatchObject({ running: 1, pending: 0 })
    const ended = live.toExecution(execution({ state: 'completed', jobs_completed: 10 }), first, none, none)
    expect(ended).toMatchObject({ in_flight: 0, jobs: { running: 0, completed: 10 } })
  })

  it('reads the hooks once they fired or failed', () => {
    const e = live.toExecution(execution({ hooks_fired_at: '2026-12-01T10:00:00', hook_error: 'boom' }), undefined, none, none)
    expect(e.hooks).toEqual({ fired_at: '2026-12-01T10:00:00Z', finished_at: null, error: 'boom' })
  })
})

describe('withStats', () => {
  it('takes the number of jobs with the state: a run listed while planning does not end with none', () => {
    const listed = live.toExecution(execution({ total_jobs: 0, jobs_completed: 0, plan_complete: false }), undefined, none, none)
    expect(noJobs(listed)).toBe('planning')
    const ended = live.withStats(listed, stats(execution({ state: 'completed', jobs_completed: 10 })))
    expect(ended.total_jobs).toBe(10)
    expect(noJobs(ended)).toBeNull()
  })

  it('follows a limit changed while the run goes on, and keeps the reason', () => {
    const e = live.toExecution(execution({ rate_limit: 60, reason: 'replay' }), undefined, none, none)
    expect(e).toMatchObject({ rate_limit: 60, record_rate_limit: null, reason: 'replay' })
    const now = live.withStats(e, stats(execution({ rate_limit: 0, record_rate_limit: 900, reason: 'replay' })))
    expect(now).toMatchObject({ rate_limit: 0, record_rate_limit: 900, reason: 'replay' })
  })

  it('splits the jobs by state and reads checkpoints, children, hooks and records', () => {
    const base = live.toExecution(execution(), undefined, none, none)
    const s = stats(execution(), {
      jobs_dispatched: 9,
      jobs_running: 2,
      jobs_completed: 4,
      jobs_failed: 1,
      deduplicated_jobs: 1,
      jobs_cancelled: 0,
      jobs_pending: 1,
      jobs_retry_scheduled: 2,
      child_pipelines: { counts: { started: 1, failed: 1 }, runs: [{ execution_id: 'c1', pipeline_name: 'child', status: 'started', state: 'running', records: 5, depth: 1 }, { execution_id: 'c2', pipeline_name: 'plain', status: 'failed', depth: 1, error: 'not found' }] },
      hooks: { fired_at: '2026-12-01T10:00:00', finished_at: '2026-12-01T10:00:01', error: null },
      error_message: 'oops',
      mode: 'local',
      plan_complete: false,
      records_in: 9,
    })

    const e = live.withStats(base, s)

    expect(e.jobs).toEqual({ pending: 1, dispatched: 1, running: 2, completed: 4, failed: 1, deduplicated: 1, cancelled: 0 })
    expect(e).toMatchObject({
      in_flight: 3,
      jobs_retry_scheduled: 2,
      checkpoints_total: 2,
      checkpoints_done: 1,
      error_message: 'oops',
      mode: 'local',
      plan_complete: false,
      records_in: 9,
      hooks: { fired_at: '2026-12-01T10:00:00Z', finished_at: '2026-12-01T10:00:01Z', error: null },
    })
    expect(e.children).toEqual([
      { execution_id: 'c1', pipeline_name: 'child', status: 'started', state: 'running', records: 5, depth: 1, error: null },
      { execution_id: 'c2', pipeline_name: 'plain', status: 'failed', state: null, records: null, depth: 1, error: 'not found' },
    ])
    expect(e.child_counts).toEqual({ started: 1, failed: 1 })
  })

  it('keeps what the row knew when /stats leaves it out', () => {
    const base = live.toExecution(execution(), undefined, none, none)
    const e = live.withStats(base, stats(execution(), { mode: null, plan_complete: undefined, records_in: null, checkpoints: [], hooks: { fired_at: null, finished_at: null, error: null } }))
    expect(e).toMatchObject({ state: 'running', mode: 'distributed', plan_complete: true, records_known: false, checkpoints_total: 0, children: [] })
  })

  it('takes when the run started, ended and fired its hook: the list may not hold the run', () => {
    const listed = live.toExecution(execution(), undefined, none, none)
    const over = execution({ state: 'failed', started_at: '2026-12-01T09:00:00', completed_at: '2026-12-01T10:00:00', hooks_fired_at: '2026-12-01T10:00:01' })
    const ended = live.withStats(listed, stats(over))
    expect(ended).toMatchObject({ started_at: '2026-12-01T09:00:00Z', completed_at: '2026-12-01T10:00:00Z', hooks: { fired_at: '2026-12-01T10:00:01Z' } })
    // Retried: running again, so it has no end and no hook result yet.
    expect(ended.idle_periods).toEqual([])
    const idle_periods = [{ ended_at: '2026-12-01T10:00:00.000', reopened_at: '2026-12-02T10:00:00.000' }]
    const again = live.withStats(ended, stats(execution({ started_at: '2026-12-01T09:00:00', idle_periods })))
    expect(again).toMatchObject({ started_at: '2026-12-01T09:00:00Z', completed_at: null, hooks: null })
    const kept = { state: null, total_jobs: null, jobs_completed: null, jobs_failed: null, jobs_running: null, jobs_requeued: null, records_requeued: null, error_type: null }
    expect(again.idle_periods).toEqual([{ ...kept, ended_at: '2026-12-01T10:00:00.000Z', reopened_at: '2026-12-02T10:00:00.000Z' }])
    const ran = { state: 'failed', total_jobs: 10, jobs_completed: 7, jobs_failed: 3, jobs_running: 1, jobs_requeued: 2, records_requeued: 9, error_type: 'KeyError' }
    const told = live.withStats(ended, stats(execution({ idle_periods: [{ ...idle_periods[0], ...ran }] })))
    expect(told.idle_periods[0]).toMatchObject(ran)
  })

  it('counts the jobs saved so far while the run is planned, and a list row keeps them', () => {
    const planning = execution({ total_jobs: 0, jobs_dispatched: 0, jobs_completed: 0, plan_complete: false })
    const e = live.withStats(live.toExecution(planning, undefined, none, none), stats(planning, { jobs_pending: 2000 }))
    expect(e).toMatchObject({ total_jobs: 2000, jobs: { pending: 2000 } })
    expect(jobCount(e)).toBe('2,000 jobs so far')
    expect(live.toExecution(planning, e, none, none)).toMatchObject({ total_jobs: 2000, jobs: { pending: 2000 } })
    const failed = live.toExecution({ ...planning, state: 'failed' }, e, none, none)
    expect(failed).toMatchObject({ total_jobs: 2000, jobs: { pending: 0, cancelled: 2000 } })
    expect(jobCount(failed)).toBe('2,000 jobs')
  })
})

describe('splitError', () => {
  it('reads "Type: message" and names anything else Error', () => {
    expect(live.splitError('reflowfy.core.exceptions.DestinationError: HTTP 503\nTraceback')).toEqual({ type: 'DestinationError', message: 'HTTP 503' })
    expect(live.splitError('TimeoutError: timed out after 5s')).toEqual({ type: 'TimeoutError', message: 'timed out after 5s' })
    expect(live.splitError('2 of 4 jobs failed')).toEqual({ type: 'Error', message: '2 of 4 jobs failed' })
    expect(live.splitError('plain', 'KeyError')).toEqual({ type: 'KeyError', message: 'plain' })
    expect(live.splitError(null)).toEqual({ type: 'Error', message: 'No message' })
  })

  it('takes a type only from lower-case module segments and a class name holding the word', () => {
    expect(live.splitError('Module.ValueError: bad')).toEqual({ type: 'Error', message: 'Module.ValueError: bad' })
    expect(live.splitError('Error: bare')).toEqual({ type: 'Error', message: 'Error: bare' })
    expect(live.splitError('valueError: lower case')).toEqual({ type: 'Error', message: 'valueError: lower case' })
    expect(live.splitError('KeyboardInterrupt:')).toEqual({ type: 'KeyboardInterrupt', message: '' })
    expect(live.splitError(': no type')).toEqual({ type: 'Error', message: ': no type' })
  })
})

describe('toJob', () => {
  it('reads the stats the worker stored, and the slice of the source it read', () => {
    const j = live.toJob(jobRow({
      job_id: 'j1',
      execution_id: 'e1',
      state: 'completed',
      batch_number: 2,
      attempts: 1,
      created_at: '2026-12-01T10:00:00',
      updated_at: '2026-12-01T10:00:05',
      job_payload: { source: { type: 'SqlSource', config: { table: 'orders', lo: 0, hi: 100, nested: { a: 1 }, nothing: null } } },
      stats: {
        duration_seconds: 1.25,
        records_input: 100,
        records_output: 98,
        records_skipped: 2,
        records_deduplicated: 0,
        record_skip_reasons: { missing: 2 },
        transformation_times: { add_tax: 0.5 },
        step_retries: { add_tax: 1 },
        retry_count: 1,
        error_history: [{ type: 'TimeoutError', message: 'slow', at: '2026-12-01T09:59:00' }, { type: 'KeyError', message: 'x', trace_id: 't1' }],
        destination_write_time: 0.25,
        retry_scheduled: false,
        retry_in_seconds: 30,
        skip_reason: null,
        started_pipelines: { child: { runs: 1, records: 3 } },
        destinations: 2,
        destination_type: 'ApiDestination, KafkaDestination',
      },
    }))

    expect(j).toMatchObject({
      job_id: 'j1',
      state: 'completed',
      batch_number: 2,
      duration_ms: 1250,
      error_type: null,
      source: { type: 'SqlSource', slice: 'table=orders lo=0 hi=100' },
    })
    expect(j.stats).toMatchObject({
      records_fetched: 100,
      records_sent: 98,
      records_skipped: 2,
      record_skip_reasons: { missing: 2 },
      step_retries: { add_tax: 1 },
      retry_count: 1,
      retry_in_seconds: 30,
      started_pipelines: { child: { runs: 1, records: 3 } },
      destinations: 2,
      destination_type: 'ApiDestination, KafkaDestination',
    })
    expect(j.stats.steps).toEqual([{ name: 'add_tax', mode: 'batch', records_in: null, records_out: null, duration_ms: 500, concurrency: null, skip_reasons: {} }])
    expect(
      live.toJob(jobRow({
        job_id: 'j2',
        stats: {
          steps: [
            { name: 'lookup', mode: 'per_record', records_in: 4, records_out: 3, duration_ms: 12.3, concurrency: 8, skip_reasons: { 'no match': 1 } },
            // Stored by a worker of another version: a mode this console does not know.
            { name: 'odd', mode: 'weird', records_in: 0, records_out: 0, duration_ms: 0 },
          ],
          transformation_times: { lookup: 0.0123 },
        },
      })).stats.steps,
    ).toEqual([
      { name: 'lookup', mode: 'per_record', records_in: 4, records_out: 3, duration_ms: 12.3, concurrency: 8, skip_reasons: { 'no match': 1 } },
      { name: 'odd', mode: 'sync', records_in: 0, records_out: 0, duration_ms: 0, concurrency: null, skip_reasons: {} },
    ])
    expect(j.stats.error_history).toEqual([
      { type: 'TimeoutError', message: 'slow', at: '2026-12-01T09:59:00Z', trace_id: null },
      { type: 'KeyError', message: 'x', at: '', trace_id: 't1' },
    ])
  })

  it('times a job from its dispatch to its end without stats, and names its error', () => {
    const j = live.toJob(jobRow({ job_id: 'j2', dispatched_at: '2026-12-01T10:00:00', completed_at: '2026-12-01T10:00:03', state: 'failed', error_message: 'KeyError: order_id' }))
    expect(j).toMatchObject({ duration_ms: 3000, error_type: 'KeyError', error_message: 'KeyError: order_id', stats: { destinations: null, destination_type: null, retry_in_seconds: null } })
    // Cancelled before a worker took it: the time it waited is not how long it ran.
    const never = { state: 'cancelled', attempts: 0, stats: null, dispatched_at: '2026-12-01T10:00:00', completed_at: '2026-12-01T10:00:09' } as const
    expect(live.toJob(jobRow(never)).duration_ms).toBeNull()
    expect(live.toJob(jobRow({ job_id: 'j3', state: 'pending', stats: null, dispatched_at: null, created_at: null, completed_at: null }))).toMatchObject({
      duration_ms: null,
      error_type: null,
      state: 'pending',
      source: { type: '', slice: '' },
    })
  })
})

describe('the message of a cancelled job', () => {
  it('is a reason, unless its last try failed', () => {
    const reason = 'The execution ended while this job waited for its record rate limit; the rest of its records were not sent'
    expect(live.toJob(jobRow({ state: 'cancelled', error_message: reason }))).toMatchObject({ error_type: null, error_message: reason })
    expect(live.toJob(jobRow({ state: 'cancelled', error_message: 'refused', stats: { error_type: 'ConnectionError' } })).error_type).toBe('ConnectionError')
  })
})

describe('toErrorGroups', () => {
  it('reads the manager\'s groups, and a type it did not store off the sample message', () => {
    const groups = live.toErrorGroups([
      errorGroup({
        error_type: 'DestinationError',
        count: 4,
        first_failed_at: '2026-12-01T10:01:00',
        last_failed_at: '2026-12-01T10:09:00',
        sample_job_id: 'b',
        sample_error_message: 'DestinationError: 503',
      }),
      errorGroup({ error_type: null, sample_job_id: 'a', sample_error_message: 'reflowfy.core.KeyError: x', first_failed_at: null }),
      errorGroup({ error_type: null, sample_job_id: 'c', sample_error_message: null, first_failed_at: null }),
    ])
    expect(groups[0]).toEqual({
      error_type: 'DestinationError',
      retry_type: 'DestinationError',
      message: '503',
      count: 4,
      first_seen: '2026-12-01T10:01:00Z',
      last_seen: '2026-12-01T10:09:00Z',
      sample_job_id: 'b',
    })
    expect(groups.slice(1).map((g) => [g.error_type, g.retry_type, g.message, g.first_seen])).toEqual([
      ['KeyError', '', 'x', ''],
      ['Error', '', 'No message', ''],
    ])
  })
})

describe('the manager\'s numbers on an execution', () => {
  it('takes the window and the per-minute rate from /stats, and a list poll keeps them', () => {
    const e = live.toExecution(execution(), undefined, none, none)
    expect(e.max_in_flight).toBe(1000)
    const watched = live.withStats(e, stats(execution(), { max_in_flight: 50, jobs_per_minute: [1, 2, 3] }))
    expect(watched).toMatchObject({ max_in_flight: 50, rate_history: [1, 2, 3], stats_read: true })
    const polled = live.toExecution(execution(), watched, none, none)
    expect(polled).toMatchObject({ max_in_flight: 50, rate_history: [1, 2, 3] })
  })

  it('names a decimal number in the slice as the job has it', () => {
    const [row] = parse(stringify([jobRow({ job_payload: { source: { type: 'ApiSource', config: { wait: new TypedNumber('30.0') } } } })])) as Parameters<typeof live.toJob>
    expect(live.toJob(row).source!.slice).toBe('wait=30.0')
  })

  it('says which lists of a job it was sent cut short', () => {
    expect(live.toJob(jobRow({ job_payload: { _truncated: { 'source.config.records': 120 } } })).payload_truncated).toEqual({
      'source.config.records': 120,
    })
    expect(live.toJob(jobRow()).payload_truncated).toEqual({})
  })
})

const NO_OPTIONS = { rate_limit: null, record_rate_limit: null, reason: null }

describe('DLQ rows', () => {
  it('reads a queued job, a settled one and an archived one', () => {
    const row = dlqRow({ id: 7, scheduled_at: '2026-12-01T10:00:00', created_at: '2026-12-01T09:00:00', reason: 'later', rate_limit: 0, record_rate_limit: 1200, error_message: 'refused', job_payload: { a: 1 } })
    expect(live.toDlq(row)).toEqual({
      job_id: '7',
      pipeline_name: 'orders_sync',
      status: 'pending',
      scheduled_for: '2026-12-01T10:00:00Z',
      created_at: '2026-12-01T09:00:00Z',
      reason: 'later',
      rate_limit: 0,
      record_rate_limit: 1200,
      error: 'refused',
      job_payload: { a: 1 },
      execution_id: null,
    })
    // Settled when processed, else when the row last changed, else when it was due.
    const ran = { ...row, status: 'completed' as const, execution_id: 'e-1' }
    expect(live.toSettled({ ...ran, processed_at: '2026-12-01T11:00:00' })).toMatchObject({ job_id: '7', archived_at: '2026-12-01T11:00:00Z', outcome: 'completed', execution_id: 'e-1' })
    expect(live.toSettled({ ...row, status: 'cancelled', updated_at: '2026-12-01T12:00:00' })).toMatchObject({ archived_at: '2026-12-01T12:00:00Z', outcome: 'cancelled' })
    expect(live.toSettled(row).archived_at).toBe('2026-12-01T10:00:00Z')
    expect(live.toArchived(archivedRow({ id: 3, archived_at: '2026-12-01T13:00:00', error_message: 'boom' }))).toEqual({
      job_id: '3',
      pipeline_name: 'orders_sync',
      archived_at: '2026-12-01T13:00:00Z',
      outcome: 'failed',
      reason: null,
      rate_limit: null,
      record_rate_limit: null,
      error: 'boom',
      execution_id: null,
      job_payload: {},
    })
  })
})

describe('read', () => {
  it('asks each route the console reads', async () => {
    const api = fakeApi()

    expect((await live.read.pipelines()).pipelines.map((p) => p.name)).toEqual(['orders_sync', 'enrich_users'])
    expect(await live.read.schedules()).toHaveLength(1)
    // The list is a plain array, newest first (the manager's GET /executions).
    expect((await live.read.executions()).map((e) => e.execution_id)).toEqual(['e-run-0001', 'e-done-0002', 'e-old-0003'])
    expect(api.sent('GET', /^\/executions$/)[0].query).toEqual({ limit: '200' })
    expect((await live.read.stats('e-run-0001')).jobs_running).toBe(2)
    await live.read.jobs('e-run-0001', jobsQuery({ ...EVERY_JOB, states: ['failed'] }, 50, 25))
    expect(api.sent('GET', /\/jobs$/)[0].query).toEqual({ state: 'failed', offset: '50', limit: '25', compact: 'true' })
    await live.read.jobs('e-run-0001', jobsQuery(EVERY_JOB, 0, 25))
    expect(api.sent('GET', /\/jobs$/)[1].query).toEqual({ offset: '0', limit: '25', compact: 'true' })
    expect(await live.read.errors('e-done-0002')).toHaveLength(1)
    expect(api.sent('GET', /\/errors$/)[0].query).toEqual({ group: 'error_type' })
    // A failure of any kind, a 404 too, must not read as a day.
    api.db.day = null
    await expect(live.read.day()).rejects.toThrow('Not Found')
    const again = api.fail('GET', /^\/stats\/errors$/, 502, {})
    await expect(live.read.day()).rejects.toThrow('The manager is unavailable')
    again()
    const group = errorGroup({ error_type: 'KeyError' })
    api.db.day = { groups: [group] }
    expect(await live.read.day()).toEqual({ errors: [group] })
    const since = Date.parse(String(api.sent('GET', /^\/stats\/errors$/)[1].query.since))
    await live.read.day('orders_sync')
    expect(api.sent('GET', /^\/stats\/errors$/).at(-1)!.query).toMatchObject({ pipeline: 'orders_sync', parts: '24' })
    expect(Math.abs(Date.now() - 24 * 3_600_000 - since)).toBeLessThan(60_000)
    expect((await live.read.dlq('pending')).jobs).toHaveLength(1)
    expect((await live.read.dlq('completed')).jobs).toHaveLength(0)
    expect(api.sent('GET', /^\/dlq\/jobs$/).map((c) => c.query)).toEqual([
      { status_filter: 'pending', limit: '500', compact: 'true' },
      { status_filter: 'completed', limit: '200', compact: 'true' },
    ])
    expect((await live.read.archive()).jobs).toEqual([])
  })
})

describe('write', () => {
  const pipeline = (over: Partial<Pipeline> = {}) => ({ ...live.toPipeline(PIPELINE, []), ...over })

  it('sends each execution action to its route', async () => {
    const api = fakeApi()
    await live.write.pause('e-run-0001')
    await live.write.resume('e-run-0001')
    await live.write.retryFailed('e-done-0002', 'DestinationError')
    await live.write.retryFailed('e-done-0002', '')
    await live.write.retryFailed('e-done-0002', null)
    await live.write.forceFail('e-run-0001', '')
    await live.write.cancel('e-done-0002').catch(() => undefined)

    expect(api.calls.filter((c) => c.method !== 'GET').map((c) => `${c.method} ${c.path}`)).toEqual([
      'POST /executions/e-run-0001/pause',
      'POST /executions/e-run-0001/resume',
      'POST /executions/e-done-0002/retry-failed',
      'POST /executions/e-done-0002/retry-failed',
      'POST /executions/e-done-0002/retry-failed',
      'PATCH /executions/e-run-0001/state',
      'POST /executions/e-done-0002/cancel',
    ])
    // Empty is a group of its own (jobs stored without a type), not "every job".
    expect(api.sent('POST', /retry-failed/).map((c) => c.query)).toEqual([{ error_type: 'DestinationError' }, { error_type: '' }, {}])
    expect(api.sent('PATCH', /state$/)[0].body).toEqual({ state: 'failed', error_message: null })
  })

  it('runs a pipeline with scalars in the query and lists in the body', async () => {
    const api = fakeApi()

    const r = await live.write.run(pipeline(), { region: 'eu', limit: 5, tags: ['a', 'b'], blank: '', gone: null, obj: { x: 1 } }, 'local', { rate_limit: 60, record_rate_limit: 0, reason: 'a & b' })

    expect(r.execution_id).toMatch(/^e-new-/)
    const [call] = api.sent('POST', /\/run$/)
    expect(call.path).toBe('/pipelines/sales/orders_sync/run')
    // Empty text is a value; null is none that a query can hold.
    expect(call.query).toEqual({ mode: 'local', rate_limit: '60', record_rate_limit: '0', run_reason: 'a & b', region: 'eu', limit: '5', blank: '', obj: '{"x":1}' })
    expect(call.body).toEqual({ tags: ['a', 'b'] })
  })

  it('sends no body when the pipeline takes no list', async () => {
    const api = fakeApi()
    await live.write.run(live.toPipeline({ ...PIPELINE, parameters: [] }, []), {}, 'distributed', NO_OPTIONS)
    expect(api.sent('POST', /\/run$/)[0]).toMatchObject({ path: '/pipelines/sales/orders_sync/run', query: { mode: 'distributed' }, body: null })
  })

  it('sends a push run’s records in the body', async () => {
    const api = fakeApi()
    await live.write.run(live.toPipeline(PUSH_PIPELINE, []), { records: [{ id: 1 }], ratio: 0.2 }, 'local', NO_OPTIONS)
    expect(api.sent('POST', /\/run$/)[0]).toMatchObject({ query: { mode: 'local', ratio: '0.2' }, body: { records: [{ id: 1 }] } })
  })

  it('pauses and resumes one schedule or all of a pipeline', async () => {
    const api = fakeApi()
    expect(await live.write.pauseSchedules('orders_sync', 'nightly', 'maintenance')).toMatchObject({ changed: ['nightly'] })
    expect(await live.write.resumeSchedules('orders_sync', null)).toMatchObject({ changed: ['nightly'] })
    await live.write.pauseSchedules('orders_sync', null, '')
    await live.write.resumeSchedules('orders_sync', 'nightly')

    expect(api.calls.filter((c) => c.method === 'POST').map((c) => [c.path, c.body])).toEqual([
      ['/schedules/orders_sync/nightly/pause', { reason: 'maintenance' }],
      ['/schedules/orders_sync/resume', null],
      ['/schedules/orders_sync/pause', {}],
      ['/schedules/orders_sync/nightly/resume', null],
    ])
  })

  it('cancels, dispatches and schedules DLQ jobs', async () => {
    vi.useFakeTimers({ toFake: ['Date'] })
    vi.setSystemTime(new Date('2026-12-01T10:00:00Z'))
    const api = fakeApi()

    api.db.dlq.push(dlqRow({ id: 8 }))
    await live.write.cancelDlq('7')
    expect((await live.write.dispatchDlq('8')).execution_ids).toEqual(['e-dlq-0009'])
    await live.write.scheduleDlq('orders_sync', { region: 'us' }, '2026-12-01T10:30:30Z', { rate_limit: 0, record_rate_limit: 600, reason: 'upstream fix' })
    await live.write.scheduleDlq('orders_sync', {}, '2026-12-01T09:00:00Z', NO_OPTIONS)
    vi.useRealTimers()

    expect(api.sent('DELETE', /dlq/)[0].path).toBe('/dlq/jobs/7')
    expect(api.sent('POST', /\/dlq\/schedule$/).map((c) => c.body)).toEqual([
      { pipeline_name: 'orders_sync', job_payload: { region: 'us' }, delay_minutes: 31, rate_limit: 0, record_rate_limit: 600, reason: 'upstream fix' },
      { pipeline_name: 'orders_sync', job_payload: {}, delay_minutes: 0 },
    ])
  })
})

describe('toHealth', () => {
  it('maps the report, the worker counts and the topic partitions', () => {
    const h = live.toHealth(systemHealth())
    expect([h.status, h.mode, h.online, h.busy, h.partitions]).toEqual(['degraded', 'distributed', 2, 1, 3])
    expect(h.components.map((c) => [c.name, c.status])).toEqual([
      ['manager', 'ok'],
      ['postgres', 'ok'],
      ['kafka', 'ok'],
      ['workers', 'degraded'],
    ])
    expect(h.workers[0]).toMatchObject({ hostname: 'worker-a', status: 'online', partitions: [0], current_job_id: 'j-0042' })
    expect(h.workers[0].heartbeat_at).toMatch(/Z$/)
  })

  it('reads missing parts as empty, and any mode but local as distributed', () => {
    const h = live.toHealth(
      systemHealth({
        mode: 'kafka',
        checked_at: 'yesterday',
        components: [{ name: 'postgres', status: 'down' }],
        workers: [],
      }),
    )
    expect([h.mode, h.online, h.busy, h.partitions, h.checked_at]).toEqual(['distributed', null, null, null, 'yesterdayZ'])
    expect(h.components).toEqual([{ name: 'postgres', status: 'down', detail: '' }])
    expect(live.toHealth(systemHealth({ mode: 'local' })).mode).toBe('local')
  })
})
