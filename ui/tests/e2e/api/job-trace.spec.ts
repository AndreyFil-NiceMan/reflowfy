// The steps of a job from its trace: what a deployment with telemetry adds to the panel of a job.
import type { Locator, Page } from '@playwright/test'
import type * as A from '../../../src/api/schema'
import { ago, history, historyStatus, jobRow, span, type FakeApi } from '../../fake/api'
import { expect, open, test } from '../fixtures'
import type { Served } from '../server'

const RUN = 'e-done-0002'
const JOB = 'j-0001'
const id = (letter: string) => letter.repeat(32)
const TRACE = /^\/analytics\/jobs\/j-0001\/trace$/

const panel = (page: Page) => page.getByRole('dialog', { name: `Job ${JOB}` })
const steps = (page: Page) => panel(page).getByRole('region', { name: 'Steps' })
const stepOf = (page: Page, name: RegExp) => steps(page).getByRole('listitem').filter({ has: page.getByRole('button', { name }) })
const names = (page: Page) => steps(page).getByRole('listitem').locator('.js-row .js-name')
const attempts = (page: Page) => panel(page).getByRole('group', { name: 'Attempts of this job' }).getByRole('button')
const said = (at: Locator, term: string) => at.locator('dt', { hasText: new RegExp(`^${term}$`) }).locator('xpath=following-sibling::dd[1]')

/** An answer with these spans, of the trace `trace_id`; `traces`: every one kept of the job. */
const kept = (trace_id: string, spans: A.TraceSpan[], traces: A.TraceRef[] = [{ trace_id, error_type: null }], truncated = false): A.JobTrace => ({ available: true, trace_id, traces, spans, truncated })

async function show(page: Page, api: FakeApi, server: Served, row: Partial<A.JobRow>, traces: Record<string, A.JobTrace>) {
  api.db.history = history({ status: historyStatus({ telemetry: true }), traces })
  api.db.jobs.set(RUN, [jobRow({ execution_id: RUN, ...row })])
  await open(page, `/executions?run=${RUN}&view=jobs&job=${JOB}`, server)
  await expect(steps(page)).toBeVisible()
  return panel(page)
}

test('a kept trace adds each send, every retry and the records that failed', async ({ page, api, server }) => {
  const drawer = await show(
    page, api, server,
    {
      stats: {
        records_input: 100, records_output: 97, records_skipped: 3, trace_id: id('a'), trace_kept: true, destination_type: 'ApiDestination, KafkaDestination', destinations: 3, step_retries: { enrich: 1 },
        steps: [{ name: 'enrich', mode: 'per_record', concurrency: 8, records_in: 100, records_out: 97, duration_ms: 200, skip_reasons: { TimeoutError: 3 } }],
      },
    },
    {
      [JOB]: kept(id('a'), [
        span('r', null, 'process_job', 0, 1000, { attributes: { outcome: 'completed' } }),
        span('f', 'r', 'source.fetch', 0, 100, { attributes: { source: 'ElasticSource', records_out: '100', 'db.pages': '4' } }),
        span('v', 'r', 'record_type.validate', 100, 10, { attributes: { records_in: '100', records_out: '100' } }),
        span('t', 'r', 'transform enrich', 110, 200, {
          attributes: { mode: 'per_record', concurrency: '8', records_in: '100', records_out: '97', records_skipped: '3' },
          events: [
            { name: 'retry', offset_ms: 120, attributes: { step: 'enrich', attempt: '1', max_attempts: '3', error_type: 'TimeoutError' } },
            { name: 'record_failed', offset_ms: 130, attributes: { record_index: '41', error_type: 'TimeoutError' } },
            { name: 'cache_miss', offset_ms: 140, attributes: { region: 'eu', tries: '2' } },
          ],
        }),
        span('o', 'r', 'route by_region', 310, 5, { attributes: { destinations: '3', records_in: '97' } }),
        span('h', 'r', 'destination.health_check', 315, 5),
        span('s', 'r', 'destination.send', 400, 600, { attributes: { destination: 'ApiDestination, KafkaDestination', records: '97' } }),
        span('s1', 's', 'send KafkaDestination', 400, 600, { attributes: { topic: 'orders-eu', records: '60' } }),
        span('s2', 's', 'send ApiDestination', 500, 100, { failed: true, attributes: { host: 'api.example.com', records: '30', 'exception.type': 'DestinationError' }, events: [{ name: 'retry', offset_ms: 510, attributes: { attempt: '2', max_attempts: '3', error_type: 'DestinationError' } }] }),
        span('s3', 's', 'send PipelineDestination', 550, 0.2, { attributes: { target_pipeline: 'enrich_users' } }),
        span('s4', 's', 'send ConsoleDestination', 560, 1, { attributes: { records: '7' } }),
      ]),
    },
  )
  await expect(names(page)).toHaveText(['Fetch from Elasticsearch', 'Check records', 'enrich3 skipped · 1 retry', 'by_region', 'Send to API, Kafka1 retry'])
  await expect(steps(page)).toContainText('Click a step for its details')

  const fetch = stepOf(page, /^Fetch/)
  await fetch.getByRole('button').click()
  // What a step wrote on its span that the panel has no words for is shown as it is.
  await expect(said(fetch, 'db.pages')).toHaveText('4')

  const enrich = stepOf(page, /^enrich/)
  await enrich.getByRole('button').click()
  await expect(said(enrich, 'Retried')).toHaveText('attempt 1 of 3 failed: TimeoutError')
  await expect(said(enrich, 'Failed')).toHaveText('record 42: TimeoutError')
  await expect(said(enrich, 'cache_miss')).toHaveText('region=eu tries=2')

  const send = stepOf(page, /^Send/)
  await expect(send.locator('> button .js-bar')).toHaveAttribute('style', 'left: 40%; width: 60%;')
  await send.getByRole('button').click()
  const sends = send.locator('.js-send')
  await expect(sends).toHaveText(['orders-eu60600 ms', 'api.example.com30100 ms', 'enrich_users<1 ms', 'ConsoleDestination71 ms'])
  await expect(sends.nth(1)).toHaveClass(/js-failed/)
  await expect(said(send, 'Retried')).toHaveText('attempt 2 of 3 failed: DestinationError')

  await drawer.getByRole('button', { name: /^Job details/ }).click()
  await expect(said(drawer, 'Trace ID').getByRole('button', { name: `Copy ${id('a')}` })).toBeVisible()
})

test('one send names where it went, from its own span or the step', async ({ page, api, server }) => {
  const stats = { records_input: 5, records_output: 5, trace_id: id('a'), trace_kept: true }
  const root = span('r', null, 'process_job', 0, 10)
  await show(page, api, server, { stats }, { [JOB]: kept(id('a'), [root, span('s', 'r', 'destination.send', 0, 5), span('s1', 's', 'send KafkaDestination', 0, 5, { attributes: { topic: 'orders' } })]) })
  await stepOf(page, /^Send/).getByRole('button').click()
  await expect(said(stepOf(page, /^Send/), 'To')).toHaveText('orders')

  api.db.history!.traces[JOB] = kept(id('a'), [root, span('s', 'r', 'destination.send', 0, 5, { attributes: { host: 'api.example.com' } })])
  await page.reload()
  await stepOf(page, /^Send/).getByRole('button').click()
  await expect(said(stepOf(page, /^Send/), 'To')).toHaveText('api.example.com')
})

test('a long trace says it was cut, and keeps the steps whose parent was left out', async ({ page, api, server }) => {
  await show(page, api, server, { stats: null }, {
    [JOB]: kept(id('a'), [span('f', 'gone', 'source.fetch', 0, 5), span('x', 'gone', 'something new', 5, 5), span('t', 'gone', 'transform add_tax', 10, 5, { attributes: { mode: 'batch', records_in: '5', records_out: '4', records_skipped: '1' } })], undefined, true),
  })
  await expect(names(page)).toHaveText(['Fetch', 'something new', 'add_tax1 skipped'])
  await expect(steps(page)).toContainText('The trace is long: only its first 3 parts were read.')
  await stepOf(page, /^add_tax/).getByRole('button').click()
  await expect(said(stepOf(page, /^add_tax/), 'Runs')).toHaveText('the whole batch at once')
  await expect(stepOf(page, /^add_tax/).locator('.js-records')).toHaveText('5 → 4')
})

test('the duplicates a trace counts are shown with what was left', async ({ page, api, server }) => {
  await show(page, api, server, { stats: { records_input: 10, records_output: 6, records_deduplicated: 4 } }, {
    [JOB]: kept(id('a'), [span('r', null, 'process_job', 0, 10), span('d', 'r', 'dedup', 0, 5, { attributes: { records_in: '10', records_out: '6', records_deduplicated: '4' } })]),
  })
  await expect(names(page)).toHaveText(['Fetch', 'Remove duplicates4 already sent', 'Send'])
  await expect(stepOf(page, /^Remove/).locator('.js-records')).toHaveText('10 → 6')
})

test('an earlier attempt shows its own trace, and never the last one’s', async ({ page, api, server }) => {
  const traces = [{ trace_id: id('a'), error_type: null }, { trace_id: id('b'), error_type: 'ConnectionError' }]
  const drawer = await show(
    page, api, server,
    { stats: { records_input: 5, records_output: 5, retry_count: 1, trace_id: id('a'), trace_kept: true, error_history: [{ type: 'ConnectionError', message: 'refused', trace_id: id('b') }] } },
    {
      [JOB]: kept(id('a'), [span('r', null, 'process_job', 0, 100), span('f', 'r', 'source.fetch', 0, 50, { attributes: { source: 'SqlSource' } })], traces),
      [id('b')]: kept(id('b'), [span('r', null, 'process_job', 0, 1500, { failed: true, started_at: '2026-12-01T10:00:00Z' }), span('f', 'r', 'source.fetch', 0, 1000, { failed: true, attributes: { 'exception.type': 'ConnectionError' } })], traces),
    },
  )
  await expect(names(page)).toHaveText(['Fetch from SQL', 'Send'])
  await expect(attempts(page)).toHaveText(['Attempt 2, last', 'Attempt 1'])
  const release = server.hold('GET', TRACE)
  await attempts(page).nth(1).click()
  await expect(steps(page)).toContainText('Reading the trace…')
  await expect(steps(page).getByRole('listitem')).toHaveCount(0)
  release()
  await expect(names(page)).toHaveText(['FetchFailed here', 'add_taxDid not run', 'stampDid not run', 'Send to KafkaDid not run'])
  await expect(said(stepOf(page, /^Fetch/), 'Error')).toHaveText('ConnectionError')
  expect(api.sent('GET', TRACE).at(-1)!.query).toEqual({ trace_id: id('b') })
  // How long it took, and when it began, are in its trace alone.
  await expect(drawer.locator('.job-outcome')).toContainText('Failed2s')
  await expect(drawer.locator('.job-outcome')).toContainText('1 Dec 2026')
})

for (const [how, arrange, text] of [
  ['refused', (api: FakeApi) => api.fail('GET', TRACE, 503, { detail: 'ClickHouse did not answer (OperationalError)' }), 'The trace could not be read: ClickHouse did not answer (OperationalError)'],
  ['past its retention', (api: FakeApi) => (api.db.history!.traces[id('b')] = { available: false, reason: 'the trace has not arrived yet, or is past the retention', trace_id: id('b'), traces: [] }), 'The steps of an earlier attempt come from its trace, and this one’s is not available.'],
] as const)
  test(`an earlier attempt whose trace is ${how} says so`, async ({ page, api, server }) => {
    const traces = [{ trace_id: id('a'), error_type: null }, { trace_id: id('b'), error_type: 'ConnectionError' }]
    await show(
      page, api, server,
      { stats: { records_input: 5, records_output: 5, retry_count: 1, trace_id: id('a'), error_history: [{ type: 'ConnectionError', message: 'refused', trace_id: id('b') }] } },
      { [JOB]: kept(id('a'), [span('r', null, 'process_job', 0, 100), span('f', 'r', 'source.fetch', 0, 50)], traces) },
    )
    await expect(steps(page)).toContainText('Click a step for its details')
    arrange(api)
    await attempts(page).nth(1).click()
    await expect(steps(page)).toContainText(text)
    // The last attempt still has its own.
    await attempts(page).nth(0).click()
    await expect(names(page)).toHaveText(['Fetch', 'Send'])
  })

test('the attempts from before “Retry failed jobs” are found by their traces', async ({ page, api, server }) => {
  const traces = [
    { trace_id: id('a'), error_type: null },
    { trace_id: id('c'), error_type: 'KeyError' },
    { trace_id: id('d'), error_type: null },
  ]
  const drawer = await show(page, api, server, { stats: { records_input: 5, records_output: 5, trace_id: id('a'), trace_kept: true } }, {
    [JOB]: kept(id('a'), [span('r', null, 'process_job', 0, 10), span('f', 'r', 'source.fetch', 0, 5)], traces),
    [id('c')]: kept(id('c'), [span('r', null, 'process_job', 0, 10, { failed: true }), span('t', 'r', 'transform stamp', 0, 5, { failed: true })], traces),
    [id('d')]: kept(id('d'), [span('r', null, 'process_job', 0, 10), span('t', 'r', 'transform stamp', 0, 5)], traces),
  })
  await expect(attempts(page)).toHaveText(['Attempt 1, last', 'Earlier attempt 2 · KeyError', 'Earlier attempt 1'])
  await attempts(page).nth(1).click()
  await expect(names(page)).toHaveText(['stampFailed here', 'add_taxDid not run', 'Send to KafkaDid not run'])
  await expect(drawer.locator('[data-slot=alert]')).toHaveText('KeyErrorThe job ran again after this.')
  await attempts(page).nth(2).click()
  await expect(names(page)).toHaveText(['stamp'])
  await expect(drawer.locator('.job-outcome')).toContainText('Completed')
  await expect(drawer.locator('[data-slot=alert]')).toHaveCount(0)
})

test('an attempt known by its trace alone says who started the job again', async ({ page, api, server }) => {
  const traces = [
    { trace_id: id('a'), error_type: null },
    { trace_id: id('c'), error_type: 'KeyError' },
    { trace_id: id('b'), error_type: 'TimeoutError' },
  ]
  const ended = (outcome: string) => [span('r', null, 'process_job', 0, 10, { failed: true, attributes: { outcome } })]
  const drawer = await show(page, api, server, { stats: { records_input: 5, records_output: 5, trace_id: id('a'), trace_kept: true } }, {
    [JOB]: kept(id('a'), [span('r', null, 'process_job', 0, 10)], traces),
    [id('c')]: kept(id('c'), ended('failed'), traces),
    [id('b')]: kept(id('b'), ended('retry_scheduled'), traces),
  })
  await attempts(page).nth(2).click()
  await expect(drawer.locator('[data-slot=alert]')).toHaveText('TimeoutErrorRetried by job_retry.')
  await attempts(page).nth(1).click()
  await expect(drawer.locator('[data-slot=alert]')).toHaveText('KeyErrorRun again with “Retry failed jobs”.')
})

test('one earlier attempt has no number, and a running job takes no trace for its own', async ({ page, api, server }) => {
  const answer = kept(id('c'), [span('r', null, 'process_job', 0, 10), span('t', 'r', 'transform stamp', 0, 5)], [{ trace_id: id('c'), error_type: 'KeyError' }])
  await show(page, api, server, { state: 'running', completed_at: null, stats: null }, { [JOB]: answer, [id('c')]: answer })
  await expect(attempts(page)).toHaveText(['Attempt 1, last', 'Earlier attempt · KeyError'])
  await expect(steps(page)).toContainText('Running now. Its steps are saved when it ends.')
  await expect(steps(page)).not.toContainText('stamp')
})

test('a trace on its way is asked for again until it is there', async ({ page, api, server }) => {
  await page.clock.install()
  const traces = [{ trace_id: id('a'), error_type: null }]
  await show(page, api, server, { stats: { records_input: 5, records_output: 5, trace_id: id('a'), trace_kept: true } }, {
    [JOB]: { available: false, reason: 'the trace has not arrived yet, or is past the retention', trace_id: id('a'), traces },
  })
  await expect(steps(page)).toContainText('The trace has not arrived yet: bars show the order, not the exact start')
  api.db.history!.traces[JOB] = kept(id('a'), [span('r', null, 'process_job', 0, 10), span('f', 'r', 'source.fetch', 0, 5)])
  await page.clock.runFor(5000)
  await expect(steps(page)).toContainText('Click a step for its details')
  const asked = api.sent('GET', TRACE).length
  await page.clock.runFor(20_000)
  expect(api.sent('GET', TRACE)).toHaveLength(asked)
})

test('a panel closed while its trace is on the way asks no more', async ({ page, api, server }) => {
  await page.clock.install()
  await show(page, api, server, { stats: { records_input: 5, trace_id: id('a') } }, { [JOB]: { available: false, reason: 'not yet', trace_id: id('a'), traces: [] } })
  await expect(steps(page)).toContainText('The trace has not arrived yet')
  await page.keyboard.press('Escape')
  await expect(panel(page)).toHaveCount(0)
  const asked = api.sent('GET', TRACE).length
  await page.clock.runFor(20_000)
  expect(api.sent('GET', TRACE)).toHaveLength(asked)
})

for (const [why, arrange, text] of [
  ['not kept by the sample', (api: FakeApi) => void (api.db.history!.traces[JOB] = { available: false, reason: "this job's trace was not kept (sampling)", traces: [] }), 'This attempt’s trace was not kept: bars show the order'],
  ['not known', () => undefined, 'The trace could not be read (Job not found): bars show the order'],
  ['unreachable', (api: FakeApi) => void api.fail('GET', TRACE, 503, { detail: 'ClickHouse did not answer (OperationalError)' }), 'The trace could not be read (ClickHouse did not answer (OperationalError)): bars show the order'],
] as const)
  test(`a trace that is ${why} leaves the steps of the row`, async ({ page, api, server }) => {
    api.db.history = history({ status: historyStatus({ telemetry: true }) })
    arrange(api)
    api.db.jobs.set(RUN, [jobRow({ execution_id: RUN, stats: { records_input: 5, records_output: 5, transformation_times: { stamp: 0.1 } } })])
    const release = server.hold('GET', TRACE)
    await open(page, `/executions?run=${RUN}&view=jobs&job=${JOB}`, server)
    await expect(steps(page)).toContainText('Reading the trace: bars show the order')
    release()
    await expect(steps(page)).toContainText(text)
    await expect(names(page)).toHaveText(['Fetch', 'stamp', 'Send'])
  })

test('with telemetry off no trace is asked for', async ({ page, api, server }) => {
  api.db.history = history()
  api.db.jobs.set(RUN, [jobRow({ execution_id: RUN, stats: { records_input: 5, records_output: 5 } })])
  await open(page, `/executions?run=${RUN}&view=jobs&job=${JOB}`, server)
  await expect(steps(page)).toContainText('Tracing is off')
  expect(api.sent('GET', TRACE)).toEqual([])
})

test('a trace without its steps leaves those of the row', async ({ page, api, server }) => {
  await show(page, api, server, { stats: { records_input: 5, records_output: 5, trace_id: id('a'), timeline: [{ step: 'source.fetch', start_ms: 1, duration_ms: 9 }, { step: 'destination.send', start_ms: 10, duration_ms: 30 }] } }, {
    [JOB]: kept(id('a'), [span('r', null, 'process_job', 0, 40)]),
  })
  await expect(stepOf(page, /^Send/).locator('.js-took')).toHaveText('30 ms')
  await expect(steps(page)).toContainText('Click a step for its details')
})

const limited = (timeline: A.TimelineStep[]): Partial<A.JobRow> => ({
  state: 'failed',
  error_message: 'JobTimeoutError: still running after 60 s',
  stats: { records_input: 5, error_type: 'JobTimeoutError', trace_id: id('a'), trace_kept: true, timeline },
})
const ROOT = span('r', null, 'process_job', 0, 100, { failed: true })
const FETCH = span('f', 'r', 'source.fetch', 0, 10)

for (const [how, spans, took] of [
  ['stopped', [ROOT, FETCH, span('t', 'r', 'transform add_tax', 10, 80, { attributes: { stopped_by: 'CancelledError' } })], '80 ms'],
  ['never returned', [ROOT, FETCH], '90 ms'],
  ['never returned, and the root was not read', [FETCH], '90 ms'],
] as const)
  test(`a step the time limit ended is the one that failed: ${how}`, async ({ page, api, server }) => {
    await show(page, api, server, limited([{ step: 'source.fetch', start_ms: 0, duration_ms: 10 }, { step: 'transform add_tax', start_ms: 10, duration_ms: 90, failed: true }]), { [JOB]: kept(id('a'), [...spans]) })
    const failed = stepOf(page, /^add_tax/)
    await expect(failed).toContainText('Failed here')
    await expect(failed.locator('.js-took').first()).toHaveText(took)
    await expect(steps(page).getByText('Failed here')).toHaveCount(1)
  })

test('a job sent in slices lists each step once, with the time of all its runs', async ({ page, api, server }) => {
  const run = (key: string, offset: number, ms: number, over = {}) => span(key, 'r', 'transform stamp', offset, ms, { attributes: { mode: 'per_record' }, ...over })
  await show(page, api, server, {
    stats: {
      records_input: 60, records_output: 60, trace_id: id('a'), destination_write_time: 0.02,
      steps: [
        { name: 'stamp', mode: 'per_record', records_in: 60, records_out: 60, duration_ms: 30 },
        { name: 'stamp', mode: 'skipped', records_in: 20, records_out: 20, duration_ms: 0 },
      ],
    },
  }, {
    [JOB]: kept(id('a'), [
      span('r', null, 'process_job', 0, 100), run('1', 0, 10), run('2', 20, 15, { events: [{ name: 'retry', offset_ms: 21, attributes: { attempt: '1', max_attempts: '2', error_type: 'TimeoutError' } }] }),
      span('n', 'r', 'transform stamp', 40, 1, { attributes: { mode: 'skipped' } }), span('s', 'r', 'destination.send', 50, 20, { attributes: { records: '20' } }),
    ]),
  })
  await expect(names(page)).toHaveText(['Fetch', 'stamp1 retry', 'stampNot applied', 'Send'])
  await expect(steps(page).getByRole('listitem').nth(1).locator('.js-took')).toHaveText('25 ms')
  // The trace is of the last slice alone: the row counts every one.
  await expect(stepOf(page, /^Send/).locator('.js-records')).toHaveText('60')
})

test('a failed send says what it was given, not that it sent it', async ({ page, api, server }) => {
  await show(page, api, server, { state: 'failed', error_message: 'DestinationError: HTTP 503', stats: { records_input: 5, records_output: 0, error_type: 'DestinationError', trace_id: id('a') } }, {
    [JOB]: kept(id('a'), [ROOT, FETCH, span('h', 'r', 'destination.health_check', 10, 1), span('s', 'r', 'destination.send', 11, 50, { failed: true, attributes: { records: '5' } })]),
  })
  const send = stepOf(page, /^Send/)
  await expect(send.locator('.js-records').first()).toHaveText('5')
  // The span does not name the error; the row does.
  await expect(said(send, 'Error')).toHaveText('DestinationError')
  await expect(panel(page).locator('.job-outcome')).not.toContainText('sent')
})

test('a trace of a failed health check says what did not run', async ({ page, api, server }) => {
  await show(page, api, server, { state: 'failed', error_message: 'refused', completed_at: ago(1), stats: { records_input: 5, error_type: 'DestinationUnhealthy', trace_id: id('a') } }, {
    [JOB]: kept(id('a'), [ROOT, FETCH, span('t', 'r', 'transform add_tax', 10, 1), span('t2', 'r', 'transform stamp', 11, 1), span('h', 'r', 'destination.health_check', 12, 50, { failed: true, attributes: { 'exception.type': 'DestinationUnhealthy' } })]),
  })
  await expect(names(page)).toHaveText(['Fetch', 'add_tax', 'stamp', 'Check the destinationFailed here', 'Send to KafkaDid not run'])
})

test('an earlier run whose spans carry no counts shows its steps without any', async ({ page, api, server }) => {
  const earlier = kept(id('b'), [
    span('r', null, 'process_job', 0, 100, { failed: true }), span('v', 'r', 'record_type.validate', 0, 5), span('o', 'r', 'route by_region', 5, 5),
    span('d', 'r', 'dedup', 10, 5), span('s', 'r', 'destination.send', 15, 50),
  ], [{ trace_id: id('b'), error_type: 'DestinationError' }])
  await show(page, api, server, { state: 'pending', completed_at: null, stats: null }, { [JOB]: earlier, [id('b')]: earlier })
  await attempts(page).nth(1).click()
  await expect(names(page)).toHaveText(['Check records', 'by_region', 'Remove duplicates', 'Send'])
  await expect(steps(page).locator('.js-records')).toHaveText(['', '', '', ''])
  const route = stepOf(page, /^by_region/)
  await route.getByRole('button').click()
  await expect(said(route, 'Runs')).toHaveText('a destination chosen per record')
  await expect(route.locator('dt', { hasText: 'Chose' })).toHaveCount(0)
})
