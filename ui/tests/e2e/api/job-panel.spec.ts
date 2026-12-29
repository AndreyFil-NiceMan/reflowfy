// The panel of one job, from its row in Postgres: what it did, what it waits for and why it failed.
import type { Locator, Page } from '@playwright/test'
import type * as A from '../../../src/api/schema'
import { ago, jobRow, type FakeApi } from '../../fake/api'
import { expect, open, test } from '../fixtures'
import type { Served } from '../server'

const RUN = 'e-run-0001'
const JOB = 'j-0001'

const step = (name: string, over: Partial<A.StepStats> = {}): A.StepStats => ({ name, mode: 'sync', records_in: 50, records_out: 50, duration_ms: 10, ...over })
const line = (name: string, start_ms: number, duration_ms: number, over: Partial<A.TimelineStep> = {}): A.TimelineStep => ({ step: name, start_ms, duration_ms, ...over })

const panel = (page: Page) => page.getByRole('dialog', { name: `Job ${JOB}` })
const steps = (page: Page) => panel(page).getByRole('region', { name: 'Steps' })
const stepOf = (page: Page, name: string | RegExp) => steps(page).getByRole('listitem').filter({ has: page.getByRole('button', { name }) })
const names = (page: Page) => steps(page).getByRole('listitem').locator('.js-row .js-name')
/** The box that says why an attempt failed. */
const errorOf = (drawer: Locator) => drawer.locator('[data-slot=alert]')
/** What a definition list says of `term`. */
const said = (at: Locator, term: string) => at.locator('dt', { hasText: new RegExp(`^${term}$`) }).locator('xpath=following-sibling::dd[1]')

/** Opens the job by its address, with this row behind it. */
async function show(page: Page, api: FakeApi, server: Served, row: Partial<A.JobRow>, address = `/executions?run=${RUN}&view=jobs&job=${JOB}`) {
  api.db.jobs.set(RUN, [jobRow(row)])
  await open(page, address, server)
  await expect(panel(page)).toBeVisible()
  await expect(steps(page)).toBeVisible()
  return panel(page)
}

test('a completed job shows when each step ran, from its timeline', async ({ page, api, server }) => {
  const drawer = await show(page, api, server, {
    job_payload: { source: { type: 'SqlSource', config: { id_from: 1, id_to: 2000, note: null, params: { a: 1 } } } },
    stats: {
      records_input: 1200,
      records_output: 1100,
      records_skipped: 60,
      records_deduplicated: 40,
      duration_seconds: 2,
      destination_type: 'KafkaDestination',
      steps: [
        step('record_type', { mode: 'validate', records_in: 1200, records_out: 1195, skip_reasons: { 'invalid data.amount: missing': 5 } }),
        step('stamp', { mode: 'per_record', concurrency: 16, records_in: 1195, records_out: 1140, skip_reasons: { 'no email': 50, 'test user': 5 } }),
        step('look_up', { mode: 'async', records_in: 1140, records_out: 1140 }),
        step('eur_only', { mode: 'skipped', records_in: 1140, records_out: 1140 }),
        step('add_tax', { records_in: 1140, records_out: 1140 }),
      ],
      timeline: [
        line('source.fetch', 0, 500, { records_out: 1200 }),
        line('record_type.validate', 500, 0.4, { records_in: 1200, records_out: 1195 }),
        line('transform stamp', 501, 499, { mode: 'per_record', records_in: 1195, records_out: 1140 }),
        line('transform look_up', 1000, 100),
        line('transform eur_only', 1100, 0.1, { mode: 'skipped' }),
        line('transform add_tax', 1101, 9),
        line('dedup', 1110, 90, { records_in: 1140, records_out: 1100 }),
        line('destination.health_check', 1200, 100),
        line('destination.send', 1500, 500),
      ],
    },
  })
  await expect(drawer).toContainText('orders_sync · batch 0')
  await expect(drawer).toContainText('1,200 fetched · 60 skipped · 40 already sent · 1,100 sent')
  await expect(drawer.locator('.job-outcome')).toContainText('Completed2s')
  // The health check is only worth a line when it failed.
  await expect(names(page)).toHaveText([
    'Fetch from SQL', 'Check records5 skipped', 'stamp55 skipped', 'look_up', 'eur_onlyNot applied', 'add_tax', 'Remove duplicates40 already sent', 'Send to Kafka',
  ])
  await expect(steps(page)).toContainText('Click a step for its details')

  await expect(stepOf(page, /^Fetch/).locator('.js-bar')).toHaveAttribute('style', 'left: 0%; width: 25%;')
  await expect(stepOf(page, /^Send/).locator('.js-bar')).toHaveAttribute('style', 'left: 75%; width: 25%;')
  await expect(stepOf(page, /^Check records/).locator('.js-took')).toHaveText('<1 ms')
  await expect(stepOf(page, /^stamp/).locator('.js-records')).toHaveText('1,195 → 1,140')
  await expect(stepOf(page, /^add_tax/).locator('.js-records')).toHaveText('1,140')

  for (const [name, term, text] of [
    ['Fetch', 'Reads', 'id_from=1 id_to=2000 note=null'],
    ['Check records', 'Runs', 'each record checked against record_type'],
    ['stamp', 'Runs', 'one record at a time, 16 at once'],
    ['stamp', 'Skipped 50', 'no email'],
    ['look_up', 'Runs', 'the whole batch at once, async'],
    ['eur_only', 'Why', 'should_apply_transformation said no'],
    ['add_tax', 'Runs', 'the whole batch at once'],
    ['Remove duplicates', 'Dropped 40', 'already sent by another job'],
  ]) {
    const row = stepOf(page, new RegExp(`^${name}`))
    const button = row.getByRole('button')
    if ((await button.getAttribute('aria-expanded')) !== 'true') await button.click()
    await expect(said(row, term)).toHaveText(text)
  }
  // Nothing more is known of the send, so there is nothing to open.
  await expect(stepOf(page, /^Send/).getByRole('button')).toBeDisabled()
})

test('a step is opened and closed from the keyboard', async ({ page, api, server }) => {
  await show(page, api, server, { stats: { records_input: 50, records_output: 50, steps: [step('add_tax')] } })
  const button = stepOf(page, /^add_tax/).getByRole('button')
  await button.focus()
  await page.keyboard.press('Enter')
  await expect(button).toHaveAttribute('aria-expanded', 'true')
  await expect(stepOf(page, /^add_tax/)).toContainText('the whole batch at once')
  await page.keyboard.press('Space')
  await expect(button).toHaveAttribute('aria-expanded', 'false')
  await expect(stepOf(page, /^add_tax/)).not.toContainText('the whole batch at once')
})

test('a row of an older worker has no start times, so the bars show the order only', async ({ page, api, server }) => {
  await show(page, api, server, {
    stats: {
      records_input: 50, records_output: 48, records_deduplicated: 2, destination_write_time: 0.03, destination_type: 'my_team.LedgerDestination',
      steps: [step('stamp', { mode: 'per_record' }), step('add_tax', { duration_ms: 60, mode: 'a mode of a later worker' })],
    },
  })
  await expect(steps(page)).toContainText('Tracing is off: bars show the order, not the exact start')
  await expect(names(page)).toHaveText(['Fetch', 'stamp', 'add_tax', 'Remove duplicates2 already sent', 'Send to my_team.LedgerDestination'])
  await expect(stepOf(page, /^add_tax/).locator('.js-bar')).toHaveAttribute('style', 'left: 10%; width: 60%;')
  await expect(stepOf(page, /^Send/).locator('.js-took')).toHaveText('30 ms')
  await expect(stepOf(page, /^Remove/).locator('.js-records')).toHaveText('50 → 48')
  await stepOf(page, /^stamp/).getByRole('button').click()
  await expect(said(stepOf(page, /^stamp/), 'Runs')).toHaveText('one record at a time')
  await stepOf(page, /^add_tax/).getByRole('button').click()
  await expect(said(stepOf(page, /^add_tax/), 'Runs')).toHaveText('the whole batch at once')
})

test('a row from before steps were kept shows the times it has', async ({ page, api, server }) => {
  await show(page, api, server, { stats: { records_input: 50, records_output: 50, transformation_times: { stamp: 0.25, add_tax: 1.5 } } })
  await expect(names(page)).toHaveText(['Fetch', 'stamp', 'add_tax', 'Send'])
  await expect(stepOf(page, /^stamp/).locator('.js-took')).toHaveText('250 ms')
  await expect(stepOf(page, /^add_tax/).locator('.js-took')).toHaveText('2s')
})

test('a job that lost a destination, of how many was not kept, counts the one it lost', async ({ page, api, server }) => {
  const drawer = await show(page, api, server, { stats: { records_input: 50, records_output: 50, destinations_failed_optional: 1 } })
  await expect(drawer).toContainText('1 of 1 destinations failed')
})

test('a job sent to several destinations says which it could do without', async ({ page, api, server }) => {
  const drawer = await show(page, api, server, {
    job_payload: { source: { type: 'static', config: {} } },
    stats: {
      records_input: 50, records_output: 50, destination_type: 'ApiDestination, KafkaDestination, KafkaDestination', destinations: 3, destinations_failed_optional: 1,
      steps: [step('by_region', { mode: 'route', concurrency: 4 }), step('fan_out', { mode: 'route' })],
      step_retries: { 'destination:ApiDestination': 2, 'source:StaticSource': 1 },
      started_pipelines: { enrich_users: { runs: 1, records: 1200 }, audit: { runs: 3, records: 0 } },
    },
  })
  await expect(drawer).toContainText('1 of 3 destinations failed. An optional destination does not fail the job.')
  await expect(names(page)).toHaveText(['Read the job’s records1 retry', 'by_region', 'fan_out', 'Send to API, Kafka2 retries · 1 of 3 destinations failed'])
  const route = stepOf(page, /^by_region/)
  await route.getByRole('button').click()
  await expect(said(route, 'Runs')).toHaveText('a destination chosen per record, 4 at once')
  await expect(said(route, 'Chose')).toHaveText('3 destinations')
  const second = stepOf(page, /^fan_out/)
  await second.getByRole('button').click()
  await expect(said(second, 'Runs')).toHaveText('a destination chosen per record')
  const send = stepOf(page, /^Send/)
  await send.getByRole('button').click()
  await expect(said(send, 'To')).toHaveText('3 destinations')
  await expect(said(send, 'Failed')).toHaveText('1 of 3 destinations failed: optional, so the job went on without')
  await expect(said(send, 'Retried')).toHaveText('2 times; the reasons are in the logs')
  const fetch = stepOf(page, /^Read/)
  await fetch.getByRole('button').click()
  await expect(said(fetch, 'Retried')).toHaveText('1 time; the reasons are in the logs')

  await expect(drawer.getByRole('heading', { name: 'Pipelines this job started' })).toBeVisible()
  await expect(said(drawer, 'enrich_users')).toHaveText('1 run · 1,200 records')
  await expect(said(drawer, 'audit')).toHaveText('3 runs · 0 records')
})

test('a routed job that chose one destination says one', async ({ page, api, server }) => {
  await show(page, api, server, { stats: { records_input: 5, records_output: 5, destinations: 1, steps: [step('by_region', { mode: 'route' })] } })
  await stepOf(page, /^by_region/).getByRole('button').click()
  await expect(said(stepOf(page, /^by_region/), 'Chose')).toHaveText('1 destination')
  await stepOf(page, /^Send/).getByRole('button').click()
  await expect(said(stepOf(page, /^Send/), 'To')).toHaveText('1 destination')
})

test('a job the pipeline dropped says why, and is not called sent', async ({ page, api, server }) => {
  const drawer = await show(page, api, server, { stats: { records_input: 50, records_output: 0, skip_reason: 'nothing new since yesterday' } })
  await expect(drawer).toContainText('Dropped by the pipeline: nothing new since yesterday')
  await expect(drawer).toContainText('50 fetched · 0 sent')
  await expect(names(page)).toHaveText(['Fetch'])
})

test('a deduplicated job says that its records were sent before', async ({ page, api, server }) => {
  const drawer = await show(page, api, server, {
    state: 'deduplicated',
    stats: { records_input: 50, records_output: 0, records_deduplicated: 50, timeline: [line('source.fetch', 0, 5, { records_out: 50 }), line('dedup', 5, 5, { records_in: 50 })] },
  })
  await expect(drawer.locator('.job-outcome')).toContainText('Deduplicated')
  await expect(drawer).toContainText('50 fetched · 50 already sent')
  await expect(names(page)).toHaveText(['Fetch', 'Remove duplicates50 already sent'])
  await expect(stepOf(page, /^Remove/).locator('.js-records')).toHaveText('50 → 0')
})

test('a failed job opens on the step it failed in, with its traceback and what did not run', async ({ page, api, server }) => {
  const drawer = await show(page, api, server, {
    state: 'failed',
    error_message: "reflowfy.core.exceptions.TransformationError: add_tax raised KeyError: 'amount'\nsecond line",
    error_traceback: 'Traceback (most recent call last):\n  File "/app/src/pipelines/orders.py", line 7, in add_tax',
    stats: {
      records_input: 50, records_output: 0, error_type: 'TransformationError', duration_seconds: 0.05,
      timeline: [line('source.fetch', 0, 10, { records_out: 50 }), line('transform add_tax', 10, 40, { records_in: 50, failed: true })],
    },
  })
  const alert = errorOf(drawer)
  await expect(alert).toContainText("add_tax raised KeyError: 'amount'")
  await expect(drawer).toContainText('50 fetched')
  await expect(drawer.locator('.job-outcome')).not.toContainText('sent')
  await expect(names(page)).toHaveText(['Fetch', 'add_taxFailed here', 'stampDid not run', 'Send to KafkaDid not run'])
  const failed = stepOf(page, /^add_tax/)
  await expect(failed.getByRole('button')).toHaveAttribute('aria-expanded', 'true')
  await expect(said(failed, 'Error')).toHaveText('TransformationError')
  await failed.getByRole('button').click()
  await expect(failed.getByRole('button')).toHaveAttribute('aria-expanded', 'false')
  await expect(stepOf(page, /^stamp/).getByRole('button')).toBeDisabled()

  await expect(alert).not.toContainText('orders.py')
  await alert.getByRole('button', { name: 'Traceback' }).click()
  await expect(alert).toContainText('File "/app/src/pipelines/orders.py", line 7, in add_tax')
})

for (const [how, type, message, rows] of [
  ['a refused send', 'PermanentDestinationError', 'HTTP 404 Not Found', ['Fetch', 'SendFailed here']],
  ['an unhealthy destination', 'DestinationUnhealthy', 'kafka is not reachable', ['Fetch', 'Check the destinationFailed here', 'add_taxDid not run', 'stampDid not run', 'Send to KafkaDid not run']],
  ['an unhealthy destination, as 1.2.0 said it', null, 'Destination health check failed: refused', ['Fetch', 'Check the destinationFailed here', 'add_taxDid not run', 'stampDid not run', 'Send to KafkaDid not run']],
] as const)
  test(`a failed job without a timeline still names its step: ${how}`, async ({ page, api, server }) => {
    await show(page, api, server, { state: 'failed', error_message: message, stats: { records_input: 50, ...(type ? { error_type: type } : {}) } })
    await expect(names(page)).toHaveText([...rows])
    await expect(errorOf(panel(page))).toContainText(message)
  })

test('a step listed twice in the chain is not said to be missing twice', async ({ page, api, server }) => {
  api.db.pipelines[0].steps = [{ name: 'trim', mode: 'sync' }, { name: 'add_tax', mode: 'sync' }, { name: 'trim', mode: 'sync' }]
  await show(page, api, server, {
    state: 'failed',
    error_message: 'ValueError: bad',
    stats: { error_type: 'ValueError', timeline: [line('source.fetch', 0, 1), line('transform trim', 1, 1), line('transform add_tax', 2, 1, { failed: true })] },
  })
  await expect(names(page)).toHaveText(['Fetch', 'trim', 'add_taxFailed here', 'trimDid not run', 'Send to KafkaDid not run'])
})

test('a job of a pipeline that is no longer registered names what it can', async ({ page, api, server }) => {
  api.db.pipelines = []
  await show(page, api, server, { state: 'failed', error_message: 'ValueError: bad', stats: { error_type: 'ValueError', timeline: [line('source.fetch', 0, 1, { failed: true })] } })
  await expect(names(page)).toHaveText(['FetchFailed here', 'SendDid not run'])
})

test('a job whose worker was lost says so, with no step', async ({ page, api, server }) => {
  const drawer = await show(page, api, server, { state: 'failed', attempts: 3, error_message: 'Worker lost: no result within 300s, 3 attempt(s)', stats: null })
  await expect(errorOf(drawer)).toHaveText('ErrorWorker lost: no result within 300s, 3 attempt(s)')
  await expect(steps(page)).toContainText('No step was saved for this attempt.')
  await expect(steps(page)).not.toContainText('bars show')
  // It has no stats, so there are none to show raw. From when it was sent to when it was given up.
  await expect(drawer.getByRole('button', { name: /^Raw stats/ })).toHaveCount(0)
  await expect(drawer.locator('.job-outcome')).toContainText('1m 00s')
})

for (const [text, type] of [
  ['httpx.ConnectError: refused', 'ConnectError'],
  ['Something: went wrong', 'Error'],
  ['no colon at all', 'Error'],
  ['My Module.KeyError: x', 'Error'],
])
  test(`the type of an error stored as text is read off it: ${text}`, async ({ page, api, server }) => {
    const drawer = await show(page, api, server, { state: 'failed', error_message: text })
    await expect(errorOf(drawer).locator('strong')).toHaveText(type)
    await expect(errorOf(drawer).locator('p')).toHaveText(text)
    await page.getByRole('button', { name: 'Close' }).click()
    await expect(page.getByRole('tabpanel').getByRole('row', { name: /j-0001/ })).toContainText(type)
  })

test('a retry that waits shows the failure, when it runs again and the tries before', async ({ page, api, server }) => {
  const failure = (type: string, minutes: number) => ({ type, message: `${type} said`, at: ago(minutes) })
  const drawer = await show(page, api, server, {
    state: 'pending',
    attempts: 0,
    next_attempt_at: ago(-1),
    completed_at: null,
    error_message: 'DestinationError: HTTP 503 Service Unavailable',
    stats: {
      records_input: 50, error_type: 'DestinationError', retry_count: 2, retry_scheduled: true, retry_in_seconds: 60,
      error_history: [failure('ConnectionError', 5), failure('DestinationError', 3)],
      timeline: [line('source.fetch', 0, 5), line('destination.send', 5, 5, { failed: true })],
    },
  })
  const attempts = drawer.getByRole('group', { name: 'Attempts of this job' }).getByRole('button')
  await expect(attempts).toHaveText(['Attempt 2, last', 'Attempt 1'])
  await expect(errorOf(drawer)).toContainText('Runs again 1m 00s after it failed.')
  await expect(drawer.locator('.job-outcome')).toContainText('Pending')
  await expect(names(page)).toHaveText(['Fetch', 'SendFailed here'])

  await attempts.nth(1).click()
  await expect(errorOf(drawer)).toHaveText('ConnectionErrorConnectionError saidRetried as attempt 2.')
  await expect(drawer.locator('.job-outcome')).toContainText('Failed')
  await expect(steps(page)).toContainText('The steps of an earlier attempt come from its trace, and tracing is off on this deployment.')
  await expect(drawer.getByRole('button', { name: /^Raw stats/ })).toHaveCount(0)
  await attempts.nth(0).click()
  await expect(names(page)).toHaveText(['Fetch', 'SendFailed here'])
})

test('a retry under way does not show the last try as its own', async ({ page, api, server }) => {
  const drawer = await show(page, api, server, {
    state: 'running',
    completed_at: null,
    error_message: 'ConnectionError: refused',
    stats: { records_input: 50, records_output: 20, duration_seconds: 7, error_type: 'ConnectionError', retry_count: 1, retry_scheduled: true, retry_in_seconds: 5, error_history: [{ type: 'ConnectionError', message: 'refused' }], steps: [step('add_tax')] },
  })
  await expect(drawer.getByRole('group', { name: 'Attempts of this job' }).getByRole('button')).toHaveText(['Attempt 2, last', 'Attempt 1'])
  await expect(errorOf(drawer)).toHaveCount(0)
  await expect(steps(page)).toContainText('Running now. Its steps are saved when it ends.')
  await expect(drawer.locator('.job-outcome')).toContainText('Running')
  await expect(drawer.locator('.job-outcome')).not.toContainText(/7s|fetched/)
  await page.getByRole('button', { name: 'Close' }).click()
  await expect(page.getByRole('tabpanel').getByRole('row', { name: /j-0001/ }).getByRole('cell')).toHaveText([/j-0001/, 'Running', '—', 'running', ''])
})

test('a job sent in slices shows what it sent so far while the next one runs, also after a retry', async ({ page, api, server }) => {
  const drawer = await show(page, api, server, {
    state: 'running',
    completed_at: null,
    stats: { records_input: 1000, records_output: 300, parked: true, records_left: 700, retry_count: 1, error_history: [{ type: 'ConnectionError', message: 'refused' }] },
  })
  await expect(drawer).toContainText('1,000 fetched · 300 sent · 700 to send')
  await page.getByRole('button', { name: 'Close' }).click()
  await expect(page.getByRole('tabpanel').getByRole('row', { name: /j-0001/ })).toContainText('1,000 → 300')
})

test('the attempts are numbered by how many there were, though only the last errors are kept', async ({ page, api, server }) => {
  const drawer = await show(page, api, server, {
    state: 'failed',
    error_message: 'E: five',
    stats: { error_type: 'DestinationError', retry_count: 7, error_history: ['A', 'B', 'DestinationError'].map((type) => ({ type, message: type })) },
  })
  await expect(drawer.getByRole('group', { name: 'Attempts of this job' }).getByRole('button')).toHaveText(['Attempt 8, last', 'Attempt 7', 'Attempt 6'])
})

test('a job parked between slices says how much is sent and what is left', async ({ page, api, server }) => {
  const drawer = await show(page, api, server, {
    state: 'pending', attempts: 0, completed_at: null, next_attempt_at: ago(-1),
    stats: { records_input: 1000, records_output: 300, parked: true, records_left: 700, resume_in_seconds: 28, record_rate_parks: 10, timeline: [line('source.fetch', 0, 5), line('destination.send', 5, 10)] },
  })
  await expect(drawer).toContainText('1,000 fetched · 300 sent · 700 to send')
  await expect(stepOf(page, /^Send/).locator('.js-records')).toHaveText('300')
  await expect(drawer.getByRole('group', { name: 'Attempts of this job' })).toHaveCount(0)
})

for (const [left, over, text] of [
  ['its rest known', { records_output: 300, records_left: 700 }, '1,000 fetched · 300 sent · 700 not sent'],
  ['its rest not known', { records_output: 300 }, '1,000 fetched · 300 sent · the rest not sent'],
  ['nothing sent', { records_output: 0 }, '1,000 fetched · none sent'],
] as const)
  test(`a job stopped with its run says what was not sent: ${left}`, async ({ page, api, server }) => {
    const drawer = await show(page, api, server, { state: 'cancelled', stats: { records_input: 1000, ...over } })
    await expect(drawer).toContainText(text)
  })

for (const [what, row, text] of [
  ['pending', { state: 'pending', attempts: 0 }, 'This job has not run yet.'],
  ['dispatched', { state: 'dispatched', attempts: 0 }, 'This job has not run yet.'],
  ['waiting for the records of another job', { state: 'pending', attempts: 0, stats: { dedup_waits: 2 } }, 'This job has not run yet.'],
  ['running', { state: 'running' }, 'Running now. Its steps are saved when it ends.'],
  ['cancelled before it ran', { state: 'cancelled', attempts: 0 }, 'Cancelled before it ran.'],
  ['cancelled as it ran', { state: 'cancelled', attempts: 1 }, 'No step was saved for this attempt.'],
] as const)
  test(`a job without steps says why: ${what}`, async ({ page, api, server }) => {
    const drawer = await show(page, api, server, { completed_at: null, ...row })
    await expect(steps(page)).toContainText(text)
    // It took no time that is known, and claims none.
    await expect(drawer.locator('.job-outcome').locator('strong')).toHaveCount(0)
  })

test('the job message keeps every digit, and says which lists were cut', async ({ page, api, server }) => {
  const drawer = await show(page, api, server, {
    batch_number: 3,
    attempts: 2,
    job_payload: { source: { type: 'StaticSource', config: { records: [{ id: 1234567890123456789n }], since: '2026-01-01' } }, _truncated: { 'source.config.records': 2500 } },
    stats: { records_input: 1, records_output: 1, last_id: 9007199254740993n },
  })
  await drawer.getByRole('button', { name: /^Job message/ }).click()
  await expect(drawer.locator('pre')).toContainText('"id": 1234567890123456789')
  await drawer.getByRole('button', { name: /^Raw stats/ }).click()
  await expect(drawer.locator('pre').last()).toContainText('"last_id": 9007199254740993')

  await drawer.getByRole('button', { name: /^Job details/ }).click()
  await expect(said(drawer, 'records')).toHaveText('2,500 in the job; the first 20 are shown')
  await expect(said(drawer, 'Batch')).toHaveText('3')
  await expect(said(drawer, 'Claims')).toHaveText('2')
  await expect(said(drawer, 'Source slice')).toHaveText('StaticSource · since=2026-01-01')
  await expect(drawer.getByText('Trace ID')).toHaveCount(0)
  await drawer.getByRole('button', { name: /^Job details/ }).click()
  await expect(drawer.getByText('Source slice')).toHaveCount(0)
})

test('a job with no message has none to open, and its slice may have no type', async ({ page, api, server }) => {
  const drawer = await show(page, api, server, { job_payload: {}, batch_number: null })
  await expect(drawer.getByRole('button', { name: /^Job message/ })).toHaveCount(0)
  await expect(drawer).toContainText('batch 0')
})

test.describe('where the browser lets a page use the clipboard', () => {
  test.use({ permissions: ['clipboard-read', 'clipboard-write'] })
  test('the ID and the trace ID of a job are copied', async ({ page, api, server }) => {
    const trace = 'ab'.repeat(16)
    const drawer = await show(page, api, server, { stats: { records_input: 1, records_output: 1, trace_id: trace, trace_kept: true } })
    await drawer.getByRole('button', { name: /^Job details/ }).click()
    await drawer.getByRole('button', { name: `Copy ${trace}` }).click()
    await expect(said(drawer, 'Trace ID').getByRole('button')).toHaveAccessibleName('Copied')
    expect(await page.evaluate(() => navigator.clipboard.readText())).toBe(trace)
    // It goes back to offering the copy.
    await expect(drawer.getByRole('button', { name: `Copy ${trace}` })).toBeVisible()
    await said(drawer, 'Job ID').getByRole('button').click()
    await expect(said(drawer, 'Job ID').getByRole('button')).toHaveAccessibleName('Copied')
    expect(await page.evaluate(() => navigator.clipboard.readText())).toBe(JOB)
  })
})

test('a copy the browser refuses is said to have failed', async ({ page, api, server }) => {
  await page.addInitScript(() => {
    Object.defineProperty(navigator, 'clipboard', { value: undefined })
    document.execCommand = () => false
  })
  const drawer = await show(page, api, server, {})
  await drawer.getByRole('button', { name: /^Job details/ }).click()
  const copy = said(drawer, 'Job ID').getByRole('button')
  await copy.click()
  await expect(copy).toHaveAccessibleName('Could not copy')
  await expect(copy).toHaveAccessibleName(`Copy ${JOB}`)
})

test('the logs of a job open in Kibana, for the time it ran', async ({ page, api, server }) => {
  api.db.config!.kibana_url = 'https://kibana.example/s/data/'
  const drawer = await show(page, api, server, { created_at: '2026-12-01T10:00:00', updated_at: '2026-12-01T10:10:00' })
  const logs = drawer.getByRole('link', { name: 'View logs' })
  const href = decodeURIComponent((await logs.getAttribute('href'))!)
  expect(href).toBe(
    `https://kibana.example/s/data/app/discover#/?_g=(time:(from:'2026-12-01T09:59:00.000Z',to:'2026-12-01T10:15:00.000Z'))&_a=(index:'reflowfy-logs',query:(language:kuery,query:'execution_id:"${RUN}" and job_id:"${JOB}"'))`,
  )
  await expect(logs).toHaveAttribute('target', '_blank')
  await drawer.getByRole('button', { name: 'Choose which logs' }).click()
  await expect(page.getByRole('menuitem', { name: /This job/ })).toContainText(`job_id:"${JOB}"`)
  const whole = page.getByRole('menuitem', { name: /The whole execution/ })
  await expect(whole).toContainText(`execution_id:"${RUN}"`)
  expect(decodeURIComponent((await whole.getAttribute('href'))!)).not.toContain('job_id')
})

test('the logs of a job that still runs go up to now', async ({ page, api, server }) => {
  api.db.config!.kibana_url = 'https://kibana.example'
  const drawer = await show(page, api, server, { state: 'running', completed_at: null })
  expect(decodeURIComponent((await drawer.getByRole('link', { name: 'View logs' }).getAttribute('href'))!)).toContain(',to:now)')
})

test('without a Kibana the button says how to name one', async ({ page, api, server }) => {
  const drawer = await show(page, api, server, {})
  await expect(drawer.getByRole('link', { name: 'View logs' })).toHaveCount(0)
  await drawer.getByRole('button', { name: 'View logs' }).click()
  await expect(page.getByText('The console does not know where your logs are.')).toBeVisible()
  await expect(page.getByText('observability.kibanaUrl')).toBeVisible()
})

test('a job with no known start cannot open its logs, and says so', async ({ page, api, server }) => {
  api.db.config!.kibana_url = 'https://kibana.example'
  const drawer = await show(page, api, server, { created_at: null, updated_at: null, dispatched_at: null })
  await drawer.getByRole('button', { name: 'View logs' }).click()
  await expect(page.getByText('The time this job was created is not known')).toBeVisible()
  await page.keyboard.press('Escape')
  await drawer.getByRole('button', { name: /^Job details/ }).click()
  await expect(said(drawer, 'Created')).toHaveText('—')
})

test('a job is opened from its row, reloads to the same place, and Escape closes it alone', async ({ page, api, server }) => {
  api.db.jobs.set(RUN, [jobRow({ stats: { records_input: 7, records_output: 7 } })])
  await open(page, `/executions?run=${RUN}&view=jobs`, server)
  await page.getByRole('tabpanel').getByRole('row', { name: /j-0001/ }).click()
  await expect(panel(page)).toContainText('7 fetched · 7 sent')
  await page.reload()
  await expect(panel(page)).toContainText('7 fetched · 7 sent')
  await page.keyboard.press('Escape')
  await expect(panel(page)).toHaveCount(0)
  await expect(page.getByRole('tab', { name: /^Jobs/ })).toHaveAttribute('aria-selected', 'true')
})

test('a job of another page is read by itself, and followed while it runs', async ({ page, api, server }) => {
  await page.clock.install()
  const far = jobRow({ job_id: JOB, state: 'running', completed_at: null })
  api.db.jobs.set(RUN, [...Array.from({ length: 20 }, (_, i) => jobRow({ job_id: `j-page-${i}` })), far])
  await open(page, `/executions?run=${RUN}&view=jobs&job=${JOB}`, server)
  await expect(steps(page)).toContainText('Running now')
  Object.assign(far, { state: 'completed', completed_at: ago(0), stats: { records_input: 9, records_output: 9 } })
  await page.clock.runFor(3000)
  await expect(panel(page)).toContainText('9 fetched · 9 sent')
  const reads = () => api.sent('GET', /\/jobs\/j-0001$/).length
  const read = reads()
  await page.clock.runFor(10_000)
  // It ended: nothing more to follow.
  expect(reads()).toBe(read)
})

test('a job that leaves the list behind its panel keeps open what the reader opened', async ({ page, api, server }) => {
  const e = api.db.executions.find((x) => x.execution_id === RUN)!
  const row = jobRow({ state: 'running', completed_at: null })
  api.db.jobs.set(RUN, [row])
  await open(page, `/executions?run=${RUN}&view=jobs&jstate=running&job=${JOB}`, server)
  await panel(page).getByRole('button', { name: /^Job details/ }).click()
  const release = server.hold('GET', /\/jobs\/j-0001$/)
  Object.assign(row, { state: 'completed', completed_at: ago(0), stats: { records_input: 9, records_output: 9 } })
  e.jobs_completed += 1
  await expect.poll(() => api.sent('GET', /\/jobs\/j-0001$/).length).toBe(1)
  await expect(steps(page)).toContainText('Running now')
  await expect(said(panel(page), 'Job ID')).toBeVisible()
  release()
  await expect(panel(page)).toContainText('9 fetched · 9 sent')
  await expect(said(panel(page), 'Job ID')).toBeVisible()
})

test('a job that is not in the run says so', async ({ page, api, server }) => {
  api.db.jobs.set(RUN, [])
  await open(page, `/executions?run=${RUN}&job=${JOB}`, server)
  await expect(panel(page)).toContainText('The job could not be read')
  await expect(panel(page)).toContainText(`has no job '${JOB}'`)
})

test('the panel waits for the job, then keeps what it had when a later read fails', async ({ page, api, server }) => {
  await page.clock.install()
  api.db.jobs.set(RUN, [...Array.from({ length: 20 }, (_, i) => jobRow({ job_id: `j-page-${i}` })), jobRow({ job_id: JOB, state: 'running', completed_at: null })])
  const release = server.hold('GET', /\/jobs\/j-0001$/)
  await open(page, `/executions?run=${RUN}&view=jobs&job=${JOB}`, server)
  await expect(panel(page).getByLabel('Loading')).toBeVisible()
  release()
  await expect(steps(page)).toContainText('Running now')
  api.fail('GET', /\/jobs\/j-0001$/, 502, { error: 'The manager is unavailable' })
  const before = api.sent('GET', /\/jobs\/j-0001$/).length
  await page.clock.runFor(3000)
  await expect.poll(() => api.sent('GET', /\/jobs\/j-0001$/).length).toBeGreaterThan(before)
  await expect(steps(page)).toContainText('Running now')
})

test('a failed job that kept only the type of its error, or nothing at all, is still drawn', async ({ page, api, server }) => {
  const stats = { records_input: 50, destination_type: 'KafkaDestination' }
  const drawer = await show(page, api, server, { state: 'failed', error_message: null, stats: { ...stats, error_type: 'DestinationError' } })
  await expect(errorOf(drawer)).toHaveText('DestinationError')
  await expect(names(page)).toHaveText([/^Fetch/, 'Send to KafkaFailed here'])

  api.db.jobs.set(RUN, [jobRow({ state: 'failed', error_message: null, stats })])
  await page.reload()
  await expect(names(page)).toHaveText([/^Fetch/])
  await expect(errorOf(drawer)).toHaveCount(0)
  await expect(drawer.locator('.job-outcome')).toContainText('Failed')
})
