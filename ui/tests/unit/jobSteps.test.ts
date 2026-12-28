import { describe, expect, it } from 'vitest'
import { toJob } from '../../src/api/live'
import { PIPELINES } from '../../src/api/mockData'
import type { JobRow } from '../../src/api/schema'
import { attemptsOf, jobSteps, recordsOf } from '../../src/lib/jobSteps'
import { jobRow, span } from './fakeApi'

const job = (over: Partial<JobRow> = {}) => toJob(jobRow({ job_id: 'j', execution_id: 'e', ...over }))
const labels = (...args: Parameters<typeof attemptsOf>) => attemptsOf(...args).map((a) => a.label)
const failure = (type: string, trace_id?: string) => ({ type, message: `${type} said`, trace_id })
const step = (name: string, over = {}) => ({ name, mode: 'sync', records_in: 5, records_out: 5, duration_ms: 10, ...over })

describe('the attempts of a job', () => {
  it('is one for a job that never failed', () => {
    expect(labels([job({ state: 'completed' })])).toEqual(['Attempt 1, last'])
  })

  it('counts the last failure of a failed job once', () => {
    const failed = job({ state: 'failed', stats: { error_type: 'B', retry_count: 1, error_history: [failure('A', 't1'), failure('B', 't2')], trace_id: 't2' } })
    const attempts = attemptsOf([failed])
    expect(attempts.map((a) => [a.label, a.error?.type, a.trace_id])).toEqual([
      ['Attempt 2, last', 'B', 't2'],
      ['Attempt 1', 'A', 't1'],
    ])
    expect(attempts[1].next).toBe('Retried as attempt 2.')
  })

  it('numbers them right when the history kept only the last errors', () => {
    const history = ['A', 'B', 'C', 'D', 'E'].map((t) => failure(t))
    expect(labels([job({ state: 'completed', stats: { retry_count: 8, error_history: history } })])).toEqual(
      ['Attempt 9, last', 'Attempt 8', 'Attempt 7', 'Attempt 6', 'Attempt 5', 'Attempt 4'],
    )
  })

  it('has no new attempt while a retry waits, and one without steps once it runs', () => {
    const stats = { error_type: 'A', retry_count: 1, retry_scheduled: true, error_history: [failure('A', 't1')], trace_id: 't1', records_input: 5, steps: [step('old')] }
    expect(labels([job({ state: 'pending', stats })])).toEqual(['Attempt 1, last'])
    const running = attemptsOf([job({ state: 'running', stats })])
    expect(running.map((a) => [a.label, a.error?.type, a.trace_id])).toEqual([
      ['Attempt 2, last', undefined, null],
      ['Attempt 1', 'A', 't1'],
    ])
    expect(jobSteps(running[0].own, null).rows).toEqual([])
  })

  it('adds a trace no row names: its own for a finished one, else of a run before', () => {
    const traces = [{ trace_id: 't9', error_type: 'KeyError' }]
    expect(attemptsOf([job({ state: 'completed' })], traces).map((a) => a.trace_id)).toEqual(['t9'])
    expect(labels([job({ state: 'running' })], traces)).toEqual(['Attempt 1, last', 'Earlier attempt · KeyError'])
  })

  it('tells several earlier attempts apart', () => {
    const traces = ['t3', 't2', 't1'].map((trace_id) => ({ trace_id, error_type: 'KeyError' }))
    expect(labels([job({ state: 'running' })], traces)).toEqual(['Attempt 1, last', 'Earlier attempt 3 · KeyError', 'Earlier attempt 2 · KeyError', 'Earlier attempt 1 · KeyError'])
  })
})

describe('the records of a job', () => {
  const said = (state: JobRow['state'], stats: JobRow['stats']) => recordsOf(job({ state, stats: { records_input: 60, ...stats } })).join(' · ')

  it('are sent and to send while a job sent in slices waits for its next one', () => {
    const parked = { records_output: 30, parked: true, records_left: 30 }
    expect(said('pending', parked)).toBe('60 fetched · 30 sent · 30 to send')
    expect(said('running', parked)).toBe('60 fetched · 30 sent · 30 to send')
    expect(said('cancelled', parked)).toBe('60 fetched · 30 sent · 30 not sent')
  })

  it('are what was sent in every state', () => {
    expect(said('completed', { records_output: 60 })).toBe('60 fetched · 60 sent')
    expect(said('completed', { records_output: 0, records_skipped: 60 })).toBe('60 fetched · 60 skipped · 0 sent')
    // Its slices before the one that failed.
    expect(said('failed', { records_output: 30 })).toBe('60 fetched · 30 sent')
    expect(said('failed', { records_output: 0 })).toBe('60 fetched')
    expect(said('deduplicated', { records_output: 0, records_deduplicated: 60 })).toBe('60 fetched · 60 already sent')
    expect(said('cancelled', { records_output: 10 })).toBe('60 fetched · 10 sent · the rest not sent')
    expect(said('cancelled', { records_output: 0 })).toBe('60 fetched · none sent')
  })
})

describe('the steps of an attempt', () => {
  const stats = {
    records_input: 5,
    records_output: 3,
    records_deduplicated: 1,
    destination_type: 'KafkaDestination',
    destination_write_time: 0.02,
    step_retries: { clean: 2 },
    steps: [step('clean', { mode: 'per_record', concurrency: 8, records_out: 4, skip_reasons: { 'no email': 1 } }), step('maybe', { mode: 'skipped', records_in: 4, records_out: 4 })],
  }

  it('come from the row alone without a trace, one after the other', () => {
    const { rows, total, timed } = jobSteps(job({ state: 'completed', stats, job_payload: { source: { type: 'elastic', config: { index: 'orders' } } } }), null)
    expect(timed).toBe(false)
    expect(total).toBe(40)
    expect(rows.map((r) => [r.name, r.records_in, r.records_out, r.start, r.ms, r.tag])).toEqual([
      ['Fetch from Elasticsearch', null, 5, null, null, null],
      ['clean', 5, 4, 0, 10, '1 skipped · 2 retries'],
      ['maybe', 4, 4, 10, 10, 'Not applied'],
      ['Remove duplicates', 4, 3, null, null, '1 already sent'],
      ['Send to Kafka', null, 3, 20, 20, null],
    ])
    expect(rows[1].details).toEqual([
      ['Runs', 'one record at a time, 8 at once'],
      ['Skipped 1', 'no email'],
      ['Retried', '2 times; the reasons are in the logs'],
    ])
  })

  it.each([
    ['RabbitMQDestination', 'Send to RabbitMQ'],
    ['IBMMQDestination', 'Send to IBM MQ'],
    ['S3Destination', 'Send to S3'],
    ['ConsoleDestination', 'Send to the console'],
    ['PipelineDestination, KafkaDestination', 'Send to a pipeline, Kafka'],
    ['MyKafkaDestination', 'Send to MyKafkaDestination'],
  ])('name what %s sends to', (destination_type, name) => {
    const { rows } = jobSteps(job({ state: 'completed', stats: { ...stats, destination_type } }), null)
    expect(rows.at(-1)?.name).toBe(name)
  })

  it('take their start, their sends and their events from the trace', () => {
    const spans = [
      span('r', null, 'process_job', 0, 100),
      span('f', 'r', 'source.fetch', 0, 40, { attributes: { source: 'SqlSource', records_out: '5' } }),
      span('c', 'r', 'transform clean', 40, 10, {
        events: [
          { offset_ms: 1, name: 'retry', attributes: { attempt: '1', max_attempts: '3', error_type: 'TimeoutError', step: 'clean' } },
          { offset_ms: 2, name: 'record_failed', attributes: { record_index: '0', error_type: 'KeyError' } },
        ],
      }),
      span('d', 'r', 'dedup', 50, 5, { attributes: { records_in: '4', records_out: '3', records_deduplicated: '1' } }),
      span('s', 'r', 'destination.send', 55, 45, { attributes: { destination: 'KafkaDestination', records: '3' } }),
      span('s1', 's', 'send KafkaDestination', 55, 45, { attributes: { topic: 'eu', records: '2' } }),
      span('s2', 's', 'send KafkaDestination', 55, 5, { attributes: { topic: 'us', records: '1' } }),
    ]
    const { rows, total, timed } = jobSteps(job({ state: 'completed', stats }), spans)
    expect([total, timed]).toEqual([100, true])
    expect(rows.map((r) => [r.name, r.start, r.ms])).toEqual([
      ['Fetch from SQL', 0, 40],
      ['clean', 40, 10],
      ['maybe', null, 10],
      ['Remove duplicates', 50, 5],
      ['Send to Kafka', 55, 45],
    ])
    expect(rows[1].details).toContainEqual(['Retried', 'attempt 1 of 3 failed: TimeoutError'])
    expect(rows[1].details).toContainEqual(['Failed', 'record 1: KeyError'])
    expect(rows[1].details).toContainEqual(['Skipped 1', 'no email'])
    expect(rows[4].sends.map((x) => [x.name, x.records, x.ms])).toEqual([
      ['eu', 2, 45],
      ['us', 1, 5],
    ])
  })

  it('names the step that failed, and what did not run after it', () => {
    const p = PIPELINES.find((x) => x.transformations.length > 1)!
    const [first, second] = p.transformations.map((t) => t.name)
    const spans = [
      span('r', null, 'process_job', 0, 10, { failed: true }),
      span('f', 'r', 'source.fetch', 0, 2),
      span('t', 'r', `transform ${first}`, 2, 8, { failed: true, attributes: { 'exception.type': 'ValueError', records_in: '5' } }),
    ]
    const { rows } = jobSteps(null, spans, p)
    expect(rows.slice(0, 3).map((r) => [r.name, r.status])).toEqual([
      ['Fetch', 'ok'],
      [first, 'failed'],
      [second, 'not-run'],
    ])
    expect(rows.at(-1)).toMatchObject({ status: 'not-run', tag: 'Did not run' })
    expect(rows[1].details).toContainEqual(['Error', 'ValueError'])
  })

  it('without a trace, blames the send only for an error that only a send raises', () => {
    const failed = (error_type: string) => jobSteps(job({ state: 'failed', stats: { ...stats, destination_write_time: 0, error_type } }), null).rows.at(-1)!.status
    expect(failed('PermanentDestinationError')).toBe('failed')
    expect(failed('KeyError')).toBe('ok')
  })

  it('take their start and the failed step from the row where no trace was kept', () => {
    const line = (step: string, start_ms: number, duration_ms: number, over = {}) => ({ step, start_ms, duration_ms, ...over })
    const p = PIPELINES.find((x) => x.transformations.length > 1)!
    const [first, second] = p.transformations.map((t) => t.name)
    const failed = (timeline: object[], error_type = 'ValueError') =>
      job({ state: 'failed', error_message: 'it broke', stats: { records_input: 0, duration_seconds: 0.05, error_type, timeline: timeline as never } })

    const inStep = jobSteps(failed([line('source.fetch', 1, 9, { records_out: 5 }), line(`transform ${first}`, 10, 30, { records_in: 5, failed: true })]), null, p)
    expect(inStep.timed).toBe(true)
    expect(inStep.rows.slice(0, 3).map((r) => [r.name, r.records_in, r.records_out, r.start, r.ms, r.status])).toEqual([
      ['Fetch', null, 5, 1, 9, 'ok'],
      [first, 5, null, 10, 30, 'failed'],
      [second, null, null, null, null, 'not-run'],
    ])
    expect(inStep.rows[1].details).toContainEqual(['Error', 'ValueError'])

    // The health check is listed only where the job failed in it.
    const sick = jobSteps(failed([line('source.fetch', 1, 9), ...p.transformations.map((t) => line(`transform ${t.name}`, 10, 0)), line('destination.health_check', 10, 5, { failed: true })]), null, p).rows
    expect(sick.map((r) => [r.name, r.status]).slice(-2)).toEqual([
      ['Check the destination', 'failed'],
      [sick.at(-1)!.name, 'not-run'],
    ])
    const sent = jobSteps(job({ state: 'completed', stats: { ...stats, timeline: [line('dedup', 20, 4), line('destination.health_check', 24, 5), line('destination.send', 29, 20)] } }), null).rows
    expect(sent.map((r) => [r.name, r.start, r.ms])).toEqual([
      ['Fetch', null, null],
      ['clean', null, 10],
      ['maybe', null, 10],
      ['Remove duplicates', 20, 4],
      ['Send to Kafka', 29, 20],
    ])
  })

  it('take the failed step from the row where the trace does not say it', () => {
    const timeline = [
      { step: 'source.fetch', start_ms: 1, duration_ms: 9 },
      { step: 'transform clean', start_ms: 10, duration_ms: 40, failed: true },
    ]
    const row = job({ state: 'failed', error_message: 'it took too long', stats: { records_input: 5, duration_seconds: 0.05, error_type: 'JobTimeoutError', timeline: timeline as never } })
    const root = span('r', null, 'process_job', 0, 50, { failed: true })
    const fetch = span('f', 'r', 'source.fetch', 1, 9)
    const steps = (spans: ReturnType<typeof span>[]) => jobSteps(row, spans).rows.slice(0, 2).map((r) => [r.name, r.start, r.ms, r.status])

    // Cancelled: its span ended, but not as a failure.
    expect(steps([root, fetch, span('t', 'r', 'transform clean', 11, 39, { attributes: { stopped_by: 'CancelledError' } })])).toEqual([
      ['Fetch', 1, 9, 'ok'],
      ['clean', 11, 39, 'failed'],
    ])
    // It never returned: it has no span.
    expect(steps([root, fetch])).toEqual([
      ['Fetch', 1, 9, 'ok'],
      ['clean', 10, 40, 'failed'],
    ])
  })

  it('come from the row where the trace has no steps', () => {
    const row = job({ state: 'completed', stats: { ...stats, timeline: [{ step: 'destination.send', start_ms: 29, duration_ms: 20 }] as never } })
    const { rows, timed } = jobSteps(row, [span('r', null, 'process_job', 0, 50)])
    expect(timed).toBe(true)
    expect(rows.at(-1)).toMatchObject({ name: 'Send to Kafka', start: 29, ms: 20 })
  })

  it('are listed once when a job cut into slices ran its chain again', () => {
    const ran = (name: string, start_ms: number, duration_ms: number) => ({ step: `transform ${name}`, start_ms, duration_ms })
    const timeline = [ran('a', 1, 1), ran('b', 2, 2), ran('a', 4, 3), ran('a', 10, 10), ran('b', 20, 20), ran('a', 40, 30)]
    const steps = [step('a'), step('b'), step('a')]
    const { rows } = jobSteps(job({ state: 'completed', stats: { records_input: 5, records_output: 0, steps: steps as never, timeline: timeline as never } }), null)
    expect(rows.map((r) => [r.name, r.start, r.ms])).toEqual([
      ['Fetch', null, null],
      ['a', 1, 11],
      ['b', 2, 22],
      ['a', 4, 33],
    ])
  })

  it('keep two steps of one name apart in a failed job, which has no step stats', () => {
    const ran = (name: string, start_ms: number, failed = false) => ({ step: `transform ${name}`, start_ms, duration_ms: 5, failed })
    const row = job({ state: 'failed', error_message: 'x', stats: { records_input: 0, error_type: 'KeyError', timeline: [ran('trim', 1), ran('enrich', 6), ran('trim', 11, true)] as never } })
    expect(jobSteps(row, null).rows.map((r) => [r.name, r.start, r.status])).toEqual([
      ['trim', 1, 'ok'],
      ['enrich', 6, 'ok'],
      ['trim', 11, 'failed'],
      ['Send', null, 'not-run'],
    ])
  })

  it('say which step was declined, in a failed job and beside its runs for other slices', () => {
    const line = (name: string, start_ms: number, mode: string, failed = false) => ({ step: `transform ${name}`, start_ms, duration_ms: 5, mode, failed })
    const failed = job({ state: 'failed', error_message: 'x', stats: { records_input: 0, error_type: 'KeyError', timeline: [line('eur', 1, 'skipped'), line('enrich', 6, 'sync', true)] as never } })
    expect(jobSteps(failed, null).rows.slice(0, 2).map((r) => [r.name, r.status])).toEqual([
      ['eur', 'declined'],
      ['enrich', 'failed'],
    ])

    const steps = [step('eur'), step('eur', { mode: 'skipped' })]
    const sliced = job({ state: 'completed', stats: { records_input: 5, records_output: 0, steps: steps as never, timeline: [line('eur', 1, 'skipped'), line('eur', 10, 'sync'), line('eur', 20, 'sync')] as never } })
    expect(jobSteps(sliced, null).rows.slice(1).map((r) => [r.status, r.start, r.ms])).toEqual([
      ['ok', 10, 10],
      ['declined', 1, 5],
    ])
  })

  it('fail in one place: a send of an earlier slice is not blamed for the health check', () => {
    const timeline = [{ step: 'destination.health_check', start_ms: 1, duration_ms: 5, failed: true }]
    const row = job({ state: 'failed', error_message: 'x', stats: { records_input: 5, records_output: 3, error_type: 'DestinationError', timeline: timeline as never } })
    expect(jobSteps(row, null).rows.filter((r) => r.status === 'failed').map((r) => r.name)).toEqual(['Check the destination'])
  })

  it('do not count what a failed send wrote: the row says 0, and it is not known', () => {
    const timeline = [{ step: 'destination.send', start_ms: 1, duration_ms: 5, failed: true }]
    const row = job({ state: 'failed', error_message: 'x', stats: { records_input: 5, records_output: 0, error_type: 'DestinationError', timeline: timeline as never } })
    expect(jobSteps(row, null).rows.at(-1)).toMatchObject({ status: 'failed', records_out: null })
  })

  it('count every slice of a job sent in slices, though its trace has the last one alone', () => {
    const spans = [span('r', null, 'process_job', 0, 100), span('s', 'r', 'destination.send', 55, 45, { attributes: { records: '10' } })]
    expect(jobSteps(job({ state: 'cancelled', stats: { records_input: 60, records_output: 20 } }), spans).rows.at(-1)!.records_out).toBe(20)
  })

  it('say on the send that an optional destination failed', () => {
    const { rows } = jobSteps(job({ state: 'completed', stats: { records_input: 5, records_output: 5, destinations: 2, destinations_failed_optional: 1 } }), null)
    expect(rows.at(-1)).toMatchObject({ status: 'ok', tag: '1 of 2 destinations failed', warn: true })
    const fine = jobSteps(job({ state: 'completed', stats: { records_input: 5, records_output: 5, destinations: 2, destinations_failed_optional: 0 } }), null)
    expect(fine.rows.at(-1)).toMatchObject({ tag: null, warn: false })
  })

  it('name the send for a history row that sent nothing and says no more than its error', () => {
    const rows = jobSteps(job({ state: 'failed', stats: { records_input: 5, error_type: 'DestinationError' } }), null).rows
    expect(rows.at(-1)!.status).toBe('failed')
  })

  it.each([
    ['its type', { error_message: 'x', stats: { records_input: 5, error_type: 'DestinationUnhealthy' } }],
    ['the message of 1.2.0', { error_message: 'Destination health check failed: refused', stats: { records_input: 5 } }],
  ])('name the health check for a history row that says so by %s', (_, says) => {
    const { rows } = jobSteps(job({ state: 'failed', ...says }), null)
    expect(rows.map((r) => [r.name, r.status])).toEqual([
      ['Fetch', 'ok'],
      ['Check the destination', 'failed'],
      ['Send', 'not-run'],
    ])
  })

  it('say no records for a job that kept only the times, and take them from its trace', () => {
    const row = job({ state: 'completed', stats: { records_input: 5, records_output: 4, records_deduplicated: 1, transformation_times: { stamp: 0.25 } } })
    const stamp = (spans: Parameters<typeof jobSteps>[1]) => jobSteps(row, spans).rows.find((r) => r.name === 'stamp')
    expect(stamp(null)).toMatchObject({ records_in: null, records_out: null, ms: 250 })
    expect(jobSteps(row, null).rows.find((r) => r.name === 'Remove duplicates')).toMatchObject({ records_in: null, records_out: null })
    const spans = [span('r', null, 'process_job', 0, 100), span('s', 'r', 'transform stamp', 5, 45, { attributes: { records_in: '5', records_out: '4' } })]
    expect(stamp(spans)).toMatchObject({ records_in: 5, records_out: 4 })
  })

  it('keeps a span whose name it does not know, and what it cannot word', () => {
    const { rows } = jobSteps(null, [span('x', 'gone', 'something new', 0, 1, { attributes: { waiting: 'True' } })])
    expect(rows).toMatchObject([{ name: 'something new', details: [['waiting', 'True']] }])
  })
})
