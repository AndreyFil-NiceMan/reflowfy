// What the console says of its connection to the API: finding it, losing it, polling it and
// following its live updates (GET /events).
import type { Page } from '@playwright/test'
import { ago, dlqRow, execution, listedPipeline, stats, type FakeApi } from '../../fake/api'
import { expect, open, openPipelines, test, titled, toast } from '../fixtures'

const rail = (page: Page) => page.getByRole('complementary', { name: 'Main' })
/** How many runs are open, as the sidebar counts them on every page. */
const active = (page: Page, n: number) => rail(page).getByLabel(`${n} active`)
/** A row as the stream sends it. */
const row = (over: Parameters<typeof execution>[0]) => {
  const { runtime_params: _, ...rest } = execution(over)
  return rest
}
const lists = (api: FakeApi) => api.calls.filter((c) => c.path === '/executions' && c.query.limit === '200').length

/** Chromium has no switch for it in a test: the page is told what a hidden tab is told. */
async function hide(page: Page, hidden: boolean) {
  await page.evaluate((h) => {
    Object.defineProperty(document, 'hidden', { configurable: true, get: () => h })
    document.dispatchEvent(new Event('visibilitychange'))
  }, hidden)
}

/** What has arrived is on the screen: for a check that something did not change. */
const drawn = (page: Page) => page.evaluate(() => new Promise<void>((done) => setTimeout(() => requestAnimationFrame(() => requestAnimationFrame(() => done())), 50)))

/** The console on /schedules (which itself asks for no list of runs), its stream open. */
async function following(page: Page, api: FakeApi, server: Parameters<typeof open>[2]) {
  await page.clock.install()
  await open(page, '/schedules', server)
  await titled(page, 'Schedules')
  await expect.poll(() => api.streams!.length).toBe(1)
}

test.describe('finding the API', () => {
  test('nothing is shown or made up until it answers, and it is asked again', async ({ page, api, server }) => {
    await page.clock.install()
    const heal = api.fail('GET', /^\/config$/, 503, { detail: 'starting' })
    await open(page, '/dlq', server)
    await expect(rail(page)).toContainText('Connecting')
    await expect(page.getByText('The console cannot reach Reflowfy yet')).toBeVisible()
    await expect(page.getByRole('alert')).toHaveText('starting')
    await expect(page.getByRole('heading', { name: 'DLQ' })).toBeHidden()
    await expect(rail(page)).not.toContainText('Mock data')

    heal()
    const manager = api.fail('GET', /^\/dlq\/jobs$/, 502)
    await page.clock.runFor(3000)
    await expect(rail(page)).toContainText('Live')
    await expect(page.getByRole('alert')).toHaveText('HTTP 502')
    manager()
    await page.clock.runFor(3000)
    await expect(page.getByRole('heading', { name: 'DLQ' })).toBeVisible()
    await expect(page.getByRole('alert')).toBeHidden()
  })

  test('no answer at all is not taken for a page without an API', async ({ page, server }) => {
    await page.clock.install()
    await page.route('**/config', (route) => route.abort())
    await open(page, '/', server)
    await expect(page.getByRole('alert')).toHaveText('The API did not answer.')
    await expect(rail(page)).not.toContainText('Demo')
    await page.unroute('**/config')
    await page.clock.runFor(3000)
    await titled(page, 'Overview')
    await expect(rail(page)).toContainText('reflowfy-api 9.9.9')
  })

  test('an answer that is not the API’s leaves the console on its demo data, and it says so', async ({ page, api, server }) => {
    api.fail('GET', /^\/config$/, 200, { name: 'another service' })
    await open(page, '/', server)
    await expect(rail(page)).toContainText('Mock data.')
    expect(api.calls.map((c) => c.path)).toEqual(['/config'])
  })

  test('the runs are shown before the catalog came', async ({ page, api, server }) => {
    const heal = api.fail('GET', /^\/pipelines$/, 500, 'broken')
    await open(page, '/executions', server)
    await expect(page.getByRole('table')).toContainText('orders_sync')
    await rail(page).getByRole('link', { name: /^Pipelines/ }).click()
    await expect(page.getByRole('alert')).toHaveText('HTTP 500')
    heal()
    await expect(page.getByRole('main')).toContainText('2 in 2 folders')
  })
})

test.describe('losing the API', () => {
  test('the last answer stays, marked as not updating, until it is back', async ({ page, api, server }) => {
    await following(page, api, server)
    await expect(active(page, 1)).toBeVisible()
    await server.down()
    await page.clock.runFor(4000)
    await expect(rail(page).getByRole('status')).toHaveText('Not updating. The API did not answer. Showing the last answer.')
    await expect(page.getByRole('main')).toContainText('nightly')
    await expect(active(page, 1)).toBeVisible()

    api.db.executions[0].state = 'completed'
    api.db.executions[0].completed_at = ago(0)
    await server.up()
    // The stream is asked for again after a wait that has doubled a few times by now.
    await page.clock.runFor(20_000)
    await expect(rail(page).getByRole('status')).toBeHidden()
    await expect(active(page, 1)).toBeHidden()
    await expect.poll(() => api.streams!.at(-1)!.open).toBe(true)
  })

  test('the manager being down is said, also when only the lists fail', async ({ page, api, server }) => {
    await page.clock.install()
    api.streams = null
    await open(page, '/dlq', server)
    await titled(page, 'DLQ')
    const heal = api.fail('GET', /^\/(dlq\/jobs|executions)$/, 502, {})
    await page.clock.runFor(16_000)
    await expect(rail(page).getByRole('status')).toContainText('Not updating. The manager is unavailable')
    heal()
    await page.clock.runFor(16_000)
    await expect(rail(page).getByRole('status')).toBeHidden()
  })

  test('an action whose answer was lost is not said to have failed', async ({ page, server }) => {
    await open(page, '/schedules', server)
    await titled(page, 'Schedules')
    await page.route('**/schedules/**/pause', (route) => route.abort())
    await page.getByRole('table').getByRole('button', { name: /^Pause/ }).click()
    await page.getByRole('dialog').getByRole('button', { name: /^Pause/ }).click()
    await expect(toast(page)).toContainText('it is not known whether this was done. Look before you try again.')
  })
})

test.describe('what a refusal says', () => {
  // The API's own errors, its validation's, the run routes' and the proxy's.
  const answers: [string, number, unknown, string][] = [
    ['a reason', 409, { detail: 'Execution is already paused' }, 'Execution is already paused (409)'],
    ['a field that is wrong', 422, { detail: [{ loc: ['body', 'reason'], msg: 'too long' }] }, 'reason: too long (422)'],
    ['a field that is wrong for no given reason', 422, { detail: [{ loc: ['query', 'force'] }] }, 'force: invalid (422)'],
    ['a body that is wrong as a whole', 422, { detail: [{ loc: ['body'], msg: 'not JSON' }] }, 'not JSON (422)'],
    ['no field and no reason', 422, { detail: [{}] }, 'Invalid request (422)'],
    ['an error inside the detail', 400, { detail: { error: 'No such run' } }, 'No such run (400)'],
    ['the proxy’s own error', 502, { error: 'Executions are unavailable' }, 'Executions are unavailable (502)'],
    ['nothing, for a manager that is away', 502, {}, 'The manager is unavailable (502)'],
    ['nothing the console knows', 500, { detail: { code: 7 } }, 'HTTP 500 (500)'],
    ['an empty list', 500, { detail: [] }, 'HTTP 500 (500)'],
  ]
  for (const [name, status, body, says] of answers) {
    test(`with ${name}`, async ({ page, api, server }) => {
      await open(page, '/executions?run=e-run-0001', server)
      api.fail('POST', /\/pause$/, status, body)
      await page.getByRole('dialog').getByRole('button', { name: 'Pause', exact: true }).click()
      await expect(toast(page)).toContainText(says)
      expect(api.sent('POST', /^\/executions\/e-run-0001\/pause$/)).toHaveLength(1)
    })
  }

  test('with a page of HTML, as a proxy in between answers', async ({ page, server }) => {
    await open(page, '/executions?run=e-run-0001', server)
    await page.route('**/pause', (route) => route.fulfill({ status: 504, contentType: 'text/html', body: '<h1>Gateway Timeout</h1>' }))
    await page.getByRole('dialog').getByRole('button', { name: 'Pause', exact: true }).click()
    await expect(toast(page)).toContainText('HTTP 504 (504)')
  })
})

test.describe('polling, with an API from before live updates', () => {
  test('a run that starts or ends shows within three seconds, and the stream is asked for once', async ({ page, api, server }) => {
    await page.clock.install()
    api.streams = null
    await open(page, '/schedules', server)
    await titled(page, 'Schedules')
    await expect(active(page, 1)).toBeVisible()
    api.db.executions.unshift(execution({ execution_id: 'e-new', created_at: ago(0) }))
    await page.clock.runFor(3000)
    await expect(active(page, 2)).toBeVisible()
    for (const e of api.db.executions) e.state = 'completed'
    await page.clock.runFor(3000)
    await expect(rail(page).getByLabel(/ active$/)).toBeHidden()
    await page.clock.runFor(30_000)
    expect(api.sent('GET', /^\/events$/)).toHaveLength(1)
  })

  test('the catalog is read again every fifteen seconds', async ({ page, api, server }) => {
    await page.clock.install()
    api.streams = null
    await open(page, '/schedules', server)
    await titled(page, 'Schedules')
    api.db.dlq.push(dlqRow({ id: 8, scheduled_at: ago(5) }))
    await page.clock.runFor(15_000)
    await expect(rail(page).getByLabel('1 due')).toBeVisible()
  })

  test('a run that a schedule started has the schedules read again at once', async ({ page, api, server }) => {
    await page.clock.install()
    api.streams = null
    await open(page, '/schedules', server)
    await titled(page, 'Schedules')
    const read = () => api.sent('GET', /^\/schedules$/).length
    expect(read()).toBe(1)
    api.db.executions.unshift(execution({ execution_id: 'e-nightly', triggered_by: 'schedule', created_at: ago(0) }))
    await page.clock.runFor(3000)
    await expect(active(page, 2)).toBeVisible()
    await expect.poll(read).toBe(2)
  })

  test('a slow answer is waited for, not asked for again', async ({ page, api, server }) => {
    await page.clock.install()
    api.streams = null
    await open(page, '/schedules', server)
    await titled(page, 'Schedules')
    // Held in the page: one asked before this still gets its answer, and is not counted.
    let asked = 0
    await page.route('**/executions?limit=200', () => void asked++)
    await expect.poll(async () => (await page.clock.runFor(1000), asked)).toBe(1)
    await page.clock.runFor(9000)
    expect(asked).toBe(1)
    // One with no answer for half a minute is taken for lost.
    await page.clock.runFor(24_000)
    await expect.poll(() => asked).toBe(2)
  })

  /** The next answer of `route` as it is now, kept until the function it returns is called. */
  async function keepNext(page: Page, route: string) {
    let answer = async () => {}
    await new Promise<void>((kept) => {
      void page.route(
        route,
        async (r) => {
          const response = await r.fetch()
          answer = () => r.fulfill({ response })
          kept()
        },
        { times: 1 },
      )
    })
    return answer
  }

  for (const [name, route] of [['the run', '**/e-run-0001/stats'], ['the list', '**/executions?limit=200']]) {
    test(`no count of a run goes back with a late answer of ${name}`, async ({ page, api, server }) => {
      api.streams = null
      const e = api.db.executions[0]
      Object.assign(e, { total_jobs: 90, jobs_failed: 30 })
      await open(page, '/executions?run=e-run-0001', server)
      const errors = (n: number) => page.getByRole('dialog').getByRole('tab', { name: `Errors ${n}`, exact: true })
      await expect(errors(30)).toBeVisible()
      const answer = await keepNext(page, route)
      e.jobs_failed = 50
      await expect(errors(50)).toBeVisible()
      // Nothing after it puts it right again.
      api.fail('GET', /^\/executions(\/e-run-0001\/stats)?$/, 502)
      await page.waitForTimeout(300)
      await answer()
      await page.waitForTimeout(300)
      expect(await errors(50).isVisible()).toBe(true)
    })
  }

  test('a late answer of the run still tells what the list does not', async ({ page, api, server }) => {
    api.streams = null
    const e = api.db.executions[0]
    const kept = keepNext(page, '**/e-run-0001/stats')
    await open(page, '/executions?run=e-run-0001', server)
    const answer = await kept
    api.fail('GET', /\/stats$/, 502)
    e.jobs_completed = 7
    const states = page.getByRole('dialog').getByRole('list', { name: 'Jobs by state' })
    await expect(states).toContainText('Completed 7')
    await expect(states).not.toContainText('Running')
    await answer()
    await expect(states).toContainText('Running 2')
    await expect(states).toContainText('Completed 7')
  })

  test('an answer that comes after a newer one is dropped', async ({ page, api, server }) => {
    api.streams = null
    await open(page, '/executions?run=e-run-0001', server)
    const panel = page.getByRole('dialog')
    await expect(panel).toContainText('Running')
    // Asked for before the pause, and answered after it.
    let answer = async () => {}
    const asked = new Promise<void>((held) => {
      void page.route(
        '**/executions?limit=200',
        async (route) => {
          const response = await route.fetch()
          answer = () => route.fulfill({ response })
          held()
        },
        { times: 1 },
      )
    })
    await asked
    await panel.getByRole('button', { name: 'Pause', exact: true }).click()
    await expect(panel.getByRole('button', { name: 'Resume', exact: true })).toBeVisible()
    await answer()
    await drawn(page)
    expect(await panel.getByRole('button', { name: 'Resume', exact: true }).isVisible()).toBe(true)
    expect(await active(page, 1).isVisible()).toBe(false)
  })

  test('a hidden tab asks for nothing, and catches up when it is seen again', async ({ page, api, server }) => {
    await page.clock.install()
    api.streams = null
    await open(page, '/schedules', server)
    await titled(page, 'Schedules')
    await hide(page, true)
    // What was asked just before has its answer.
    await page.clock.runFor(1000)
    const before = api.calls.length
    api.db.executions[0].state = 'completed'
    await page.clock.runFor(60_000)
    expect(api.calls).toHaveLength(before)
    await expect(active(page, 1)).toBeVisible()
    await hide(page, false)
    await expect(active(page, 1)).toBeHidden()
  })
})

test.describe('live updates', () => {
  test('take the place of polling from their first event on', async ({ page, api, server }) => {
    await following(page, api, server)
    api.streams![0].send('executions', [row({ execution_id: 'e-pushed', created_at: ago(0) })])
    await expect(active(page, 2)).toBeVisible()
    await page.clock.runFor(1000)
    const before = lists(api)
    await page.clock.runFor(9000)
    // The whole list is read with the catalog alone, every fifteen seconds.
    expect(lists(api) - before).toBeLessThanOrEqual(1)

    api.streams![0].send('executions', [row({ execution_id: 'e-pushed', state: 'completed', created_at: ago(0), completed_at: ago(0) })])
    await expect(active(page, 1)).toBeVisible()
  })

  test('are read however they are cut, comments and events of a newer manager aside', async ({ page, api, server }) => {
    await following(page, api, server)
    const [stream] = api.streams!
    stream.raw(': still here\n\n')
    stream.raw('event: weather\ndata: {"sun": true}\n\n')
    stream.raw('event: executions\n\n')
    stream.raw('event: execut')
    stream.raw(`ions\ndata: ${JSON.stringify([row({ execution_id: 'e-cut', created_at: ago(0) })])}\n`)
    await expect(active(page, 1)).toBeVisible()
    stream.raw('\n')
    await expect(active(page, 2)).toBeVisible()
    expect(stream.open).toBe(true)
  })

  test('closed with a hidden tab open again on what was deployed meanwhile', async ({ page, api, server }) => {
    await openPipelines(page, server)
    await expect.poll(() => api.streams!.length).toBe(1)
    api.streams![0].send('executions', [row({})])
    await expect(page.getByRole('link', { name: 'orders_sync', exact: true }).first()).toBeVisible()
    await hide(page, true)
    await server.down()
    api.db.pipelines.push(listedPipeline({ name: 'just_deployed' }))
    await server.up()
    await hide(page, false)
    await expect(page.getByRole('link', { name: 'just_deployed', exact: true })).toBeVisible()
  })

  test('that break off are opened again, after a wait that doubles until one tells something', async ({ page, api, server }) => {
    await following(page, api, server)
    const opened = () => api.streams!.length
    api.streams![0].end()
    // Its end is noticed, then a second passes.
    await expect.poll(async () => (await page.clock.runFor(200), opened())).toBe(2)
    // Nothing came over that one: two seconds this time.
    api.streams![1].end()
    await page.clock.runFor(1500)
    expect(opened()).toBe(2)
    await expect.poll(async () => (await page.clock.runFor(200), opened())).toBe(3)

    // Meanwhile the runs were polled; from an event on they are pushed again.
    api.streams![2].send('executions', [row({ execution_id: 'e-after', created_at: ago(0) })])
    await expect(active(page, 2)).toBeVisible()
  })

  test('that go quiet for half a minute are taken for dead', async ({ page, api, server }) => {
    await following(page, api, server)
    await page.clock.runFor(20_000)
    api.streams![0].send('executions', [row({ execution_id: 'e-heard', created_at: ago(0) })])
    await expect(active(page, 2)).toBeVisible()
    await page.clock.runFor(20_000)
    expect(api.streams![0].open).toBe(true)
    expect(api.streams).toHaveLength(1)
    await page.clock.runFor(12_000)
    await expect.poll(() => api.streams![0].open).toBe(false)
    await expect.poll(async () => (await page.clock.runFor(500), api.streams!.length)).toBe(2)
  })

  test('refused for want of a token are not asked for over and over', async ({ page, api, server }) => {
    api.fail('GET', /^\/events$/, 401)
    await page.clock.install()
    await open(page, '/schedules', server)
    await titled(page, 'Schedules')
    const asked = () => api.sent('GET', /^\/events$/).length
    await expect.poll(asked).toBe(1)
    // The runs are polled in their place.
    const before = lists(api)
    await page.clock.runFor(35_000)
    await expect.poll(() => lists(api)).toBeGreaterThan(before)
    expect(asked()).toBe(1)
  })

  test('are closed while the tab is hidden, and opened again when it is seen', async ({ page, api, server }) => {
    await following(page, api, server)
    await hide(page, true)
    await expect.poll(() => api.streams![0].open).toBe(false)
    await page.clock.runFor(60_000)
    expect(api.streams).toHaveLength(1)
    await hide(page, false)
    await expect.poll(() => api.streams!.length).toBe(2)
  })

  test('of a run a schedule started have the schedules read again at once', async ({ page, api, server }) => {
    await following(page, api, server)
    const read = () => api.sent('GET', /^\/schedules$/).length
    await expect.poll(read).toBe(1)
    api.streams![0].send('executions', [row({ execution_id: 'e-by-hand', triggered_by: 'api', created_at: ago(0) })])
    await expect(active(page, 2)).toBeVisible()
    expect(read()).toBe(1)
    api.streams![0].send('executions', [row({ execution_id: 'e-nightly', triggered_by: 'schedule', created_at: ago(0) })])
    await expect(active(page, 3)).toBeVisible()
    await expect.poll(read).toBe(2)
  })

  test('are asked for the run on the screen too, whose numbers they push', async ({ page, api, server }) => {
    const seen = execution({ execution_id: 'e-run-0001' })
    await open(page, '/executions?run=e-run-0001', server)
    const panel = page.getByRole('dialog')
    await expect(panel).toBeVisible()
    await expect.poll(() => api.streams!.at(-1)?.execution).toBe('e-run-0001')
    api.streams!.at(-1)!.send('execution', stats({ ...seen, jobs_completed: 9, total_jobs: 10, records_out: 7777 }))
    await expect(panel).toContainText('7,777')

    await panel.getByRole('button', { name: 'Close' }).click()
    await expect.poll(() => api.streams!.at(-1)?.execution).toBe(null)
    // One stream at a time.
    await expect.poll(() => api.streams!.filter((s) => s.open).length).toBe(1)
  })

  test('are not sent again from the start when a run is opened or closed', async ({ page, api, server }) => {
    await open(page, '/executions?run=e-run-0001', server)
    await expect.poll(() => api.streams!.at(-1)?.execution).toBe('e-run-0001')
    api.streams!.at(-1)!.send('executions', [row({ execution_id: 'e-run-0001' }), row({ execution_id: 'e-ancient', state: 'running', created_at: ago(60 * 24 * 9) })], 'f00.5')
    const panel = page.getByRole('dialog')
    await expect(panel).toBeVisible()
    await panel.getByRole('button', { name: 'Close' }).click()
    await expect.poll(() => api.streams!.at(-1)).toMatchObject({ execution: null, after: 'f00.5' })
    // Told only what changed since: the run it has and is not told of stays.
    api.streams!.at(-1)!.send('resumed', {})
    api.streams!.at(-1)!.send('executions', [row({ execution_id: 'e-born', state: 'running', created_at: ago(0) })], 'f00.6')
    await expect(active(page, 3)).toBeVisible()
  })

  test('win over a list asked for before them', async ({ page, api, server }) => {
    await following(page, api, server)
    const release = server.hold('GET', /^\/executions$/)
    const before = lists(api)
    // Read with the catalog, as the run stands now.
    await expect.poll(async () => (await page.clock.runFor(1000), lists(api))).toBeGreaterThan(before)
    api.streams![0].send('executions', [row({ execution_id: 'e-run-0001', state: 'completed', completed_at: ago(0) }), row({ execution_id: 'e-born', state: 'paused', created_at: ago(0) })])
    await expect(active(page, 1)).toBeHidden()
    const landed = page.waitForResponse(/\/executions\?limit=200/)
    release()
    await (await landed).finished()
    await drawn(page)
    expect(await active(page, 1).isVisible()).toBe(false)
    await page.getByRole('button', { name: 'Search (Ctrl K)' }).click()
    await page.keyboard.type('e-born')
    await expect(page.getByRole('option', { name: /orders_sync · e-born/ })).toBeVisible()
  })
})

test.describe('the server’s clock', () => {
  for (const [ahead, name] of [[0, 'the same'], [10 * 60_000, 'ten minutes ahead of this computer']] as const) {
    test(`a range is asked for in its time, when it is ${name}`, async ({ page, api, server }) => {
      api.ahead = ahead
      const began = Date.now()
      await open(page, '/errors', server)
      const since = () => api.calls.find((c) => c.path === '/stats/errors')?.query.since
      await expect.poll(since).toBeTruthy()
      const off = Date.parse(since()!) + 24 * 3_600_000 - began
      // Its Date header names a second, not an instant.
      expect(off).toBeGreaterThan(ahead - 2000)
      expect(off).toBeLessThan(ahead + 20_000)
    })
  }

  test('is this computer’s when its answers do not say', async ({ page, api, server }) => {
    api.ahead = 10 * 60_000
    await page.route((url) => !url.pathname.startsWith('/events'), async (route) => {
      if (route.request().resourceType() !== 'fetch') return route.fallback()
      const response = await route.fetch()
      const { date: _, ...headers } = response.headers()
      await route.fulfill({ response, headers })
    })
    const began = Date.now()
    await open(page, '/errors', server)
    const since = () => api.calls.find((c) => c.path === '/stats/errors')?.query.since
    await expect.poll(since).toBeTruthy()
    expect(Date.parse(since()!) + 24 * 3_600_000 - began).toBeLessThan(60_000)
    // A poll in hand would find the server gone.
    await page.unrouteAll({ behavior: 'ignoreErrors' })
  })
})
