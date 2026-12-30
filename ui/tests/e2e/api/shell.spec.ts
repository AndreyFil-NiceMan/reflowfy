// What is around every page: the sidebar, the search, the messages, the side panel, the guide.
import type { Locator, Page } from '@playwright/test'
import { ago, dlqRow, errorGroup, execution, history, historyStatus, jobRow, listedPipeline, purgedRun, stats, SCHEDULE, type FakeApi } from '../../fake/api'
import { expect, open, pick, test, titled, toast } from '../fixtures'
import type { Served } from '../server'

// A name of its own for the server: a browser gives `navigator.clipboard` to 127.0.0.1, and not to
// a plain http page of another host, which is how most deployments are opened.
test.use({ launchOptions: { args: ['--host-resolver-rules=MAP console.example 127.0.0.1', '--no-proxy-server'] } })

const rail = (page: Page) => page.getByRole('complementary', { name: 'Main' })
const search = (page: Page) => page.getByRole('combobox', { name: 'Search pipelines, executions and pages' })
const results = (page: Page) => page.getByRole('listbox', { name: 'Results' }).getByRole('option')
const chosen = (page: Page) => page.getByRole('option', { selected: true })
const address = (page: Page) => page.evaluate(() => decodeURIComponent(location.hash.slice(1)))

test.describe('the sidebar', () => {
  test('counts what needs a look, but not the runs that failed', async ({ page, api, server }) => {
    api.db.dlq.push(dlqRow({ id: 8, scheduled_at: ago(5) }), dlqRow({ id: 9, scheduled_at: ago(1) }))
    api.db.schedules.push({ ...SCHEDULE, schedule_name: 'weekly', paused: true, paused_at: ago(60) })
    api.db.executions.push(execution({ execution_id: 'e-waits', state: 'pending', created_at: ago(1) }), execution({ execution_id: 'e-yesterday', state: 'failed', created_at: ago(60 * 24) }))
    await open(page, '/settings', server)
    await expect(rail(page).getByLabel('2 active')).toBeVisible()
    await expect(rail(page).getByLabel('1 paused')).toBeVisible()
    await expect(rail(page).getByLabel('2 due')).toBeVisible()
    await expect(rail(page)).not.toContainText('failed')
  })

  test('says nothing more than where it is on a deployment at rest', async ({ page, api, server }) => {
    api.db.executions = []
    api.db.dlq = []
    await open(page, '/schedules', server)
    await titled(page, 'Schedules')
    await expect(rail(page)).toContainText('Live · this deployment')
    await expect(rail(page).getByLabel(/ (active|paused|due)$/)).toHaveCount(0)
  })

  test('a link to the page a run used to have opens its panel', async ({ page, server }) => {
    await open(page, '/executions/e-done-0002?tab=errors', server)
    await expect(page.getByRole('dialog', { name: 'orders_sync' })).toBeVisible()
    await expect.poll(() => address(page)).toBe('/executions?run=e-done-0002&view=errors')
  })

  test('the theme is switched from the top bar', async ({ page, server }) => {
    await page.emulateMedia({ colorScheme: 'dark' })
    await open(page, '/settings', server)
    await page.getByRole('button', { name: 'Switch to light mode' }).click()
    await expect(page.locator('html')).toHaveCSS('color-scheme', 'light')
    await expect(page.getByRole('group', { name: 'Theme' }).getByRole('button', { name: 'Light' })).toHaveAttribute('aria-pressed', 'true')
    await page.getByRole('button', { name: 'Switch to dark mode' }).click()
    await expect(page.locator('html')).toHaveCSS('color-scheme', 'dark')
  })
})

/** How far the text of `at` stands out from what it is written on (WCAG), with what is see-through mixed. */
const contrast = (at: Locator) =>
  at.evaluate((el) => {
    const pen = document.createElement('canvas').getContext('2d', { willReadFrequently: true })!
    const under: string[] = []
    for (let e: Element | null = el; e; e = e.parentElement) under.unshift(getComputedStyle(e).backgroundColor)
    const light = () => {
      const [r, g, b] = [...pen.getImageData(0, 0, 1, 1).data].map((c) => (c / 255 <= 0.04045 ? c / 255 / 12.92 : ((c / 255 + 0.055) / 1.055) ** 2.4))
      return 0.2126 * r + 0.7152 * g + 0.0722 * b
    }
    const paint = (color: string) => {
      pen.fillStyle = color
      pen.fillRect(0, 0, 1, 1)
    }
    under.forEach(paint)
    const ground = light()
    paint(getComputedStyle(el).color)
    const [lo, hi] = [ground, light()].sort((x, y) => x - y)
    return (hi + 0.05) / (lo + 0.05)
  })

for (const theme of ['light', 'dark'] as const)
  test(`every choice and its count can be read in ${theme}`, async ({ page, server }) => {
    await page.emulateMedia({ colorScheme: theme })
    await open(page, '/schedules', server)
    const show = page.getByRole('group', { name: 'Show' }).getByRole('button')
    await expect(show).toHaveCount(3)
    for (const c of [...(await show.all()), ...(await show.locator('span').all())]) expect(await contrast(c), await c.innerText()).toBeGreaterThanOrEqual(4.5)
    await open(page, '/dlq', server)
    const tabs = page.getByRole('main').getByRole('tab')
    await expect(tabs).toHaveCount(2)
    for (const c of await tabs.all()) expect(await contrast(c), await c.innerText()).toBeGreaterThanOrEqual(4.5)
  })

test('the content of a tab shows that it has the focus', async ({ page, server }) => {
  await open(page, '/executions?run=e-run-0001', server)
  await page.getByRole('dialog').getByRole('tab', { name: 'Overview' }).focus()
  await page.keyboard.press('Tab')
  const content = page.getByRole('tabpanel')
  await expect(content).toBeFocused()
  await expect(content).toHaveCSS('outline-style', 'solid')
})

test.describe('the place on a page', () => {
  /** Back to a list of runs that was left at 300, while it is read slowly. */
  async function backTo(page: Page, api: FakeApi, server: Served) {
    api.db.executions = Array.from({ length: 40 }, (_, i) => execution({ execution_id: `e-${i}`, state: 'completed', created_at: ago(i), completed_at: ago(i) }))
    await page.setViewportSize({ width: 1280, height: 500 })
    await open(page, '/executions', server)
    await expect(page.getByRole('table').getByRole('row').nth(12)).toBeVisible()
    await page.mouse.move(700, 300)
    await page.mouse.wheel(0, 300)
    await expect.poll(() => top(page)).toBe(300)
    await rail(page).getByRole('link', { name: 'Settings' }).click()
    await titled(page, 'Settings')
    await expect.poll(() => top(page)).toBe(0)
    const release = server.hold('GET', /^\/executions\/page$/)
    await page.goBack()
    await titled(page, 'Executions')
    await expect(page.getByText('Loading…')).toBeVisible()
    await expect(page.getByRole('table').getByRole('row')).toHaveCount(1) // the columns' names
    return release
  }
  const top = (page: Page) => page.evaluate(() => Math.round(window.scrollY))

  test('is found again by Back, though the list comes later', async ({ page, api, server }) => {
    const release = await backTo(page, api, server)
    expect(await top(page)).toBeLessThan(300)
    release()
    await expect.poll(() => top(page)).toBe(300)
  })

  test('is left to a reader who scrolls before the list came', async ({ page, api, server }) => {
    const release = await backTo(page, api, server)
    await page.mouse.wheel(0, -500)
    await expect.poll(() => top(page)).toBe(0)
    release()
    await expect(page.getByRole('table').getByRole('row').nth(12)).toBeVisible()
    expect(await top(page)).toBe(0)
  })
})

test.describe('the search', () => {
  test('lists the pages and the newest runs, and opens what is chosen with the keys', async ({ page, api, server }) => {
    for (let n = 1; n <= 6; n++) api.db.executions.push(execution({ execution_id: `run-${n}`, pipeline_name: `p${n}`, created_at: ago(100 + n) }))
    await open(page, '/settings', server)
    await expect(rail(page).getByLabel('7 active')).toBeVisible()
    await page.getByRole('button', { name: 'Search (Ctrl K)' }).click()
    await expect(search(page)).toBeFocused()
    // Eight pages, the guide, five runs.
    await expect(results(page)).toHaveCount(14)
    await expect(chosen(page)).toHaveText('Overview')
    await page.keyboard.press('ArrowUp')
    await expect(chosen(page)).toHaveText('Overview')
    await page.keyboard.press('ArrowDown')
    await page.keyboard.press('ArrowDown')
    await expect(chosen(page)).toHaveText('Pipelines')
    await expect(search(page)).toHaveAttribute('aria-activedescendant', 'opt-2')
    // The pointer chooses too.
    await results(page).filter({ hasText: 'Schedules' }).hover()
    await expect(chosen(page)).toHaveText('Schedules')
    await page.keyboard.press('Enter')
    await titled(page, 'Schedules')
    await expect(search(page)).toBeHidden()
  })

  test('opens and closes with Ctrl K and Cmd K on any keyboard, and with / outside a field', async ({ page, server }) => {
    await open(page, '/schedules', server)
    await titled(page, 'Schedules')
    await page.keyboard.press('Control+k')
    await expect(search(page)).toBeFocused()
    await page.keyboard.press('Control+k')
    await expect(search(page)).toBeHidden()
    await page.keyboard.press('Meta+K')
    await expect(search(page)).toBeFocused()
    await page.keyboard.press('Escape')
    await expect(search(page)).toBeHidden()

    // What a Hebrew layout sends for the same key, and Colemak for another one.
    const press = (key: string) => page.evaluate((k) => window.dispatchEvent(new KeyboardEvent('keydown', { key: k, code: 'KeyK', ctrlKey: true })), key)
    await press('ל')
    await expect(search(page)).toBeFocused()
    await page.keyboard.press('Escape')
    await expect(search(page)).toBeHidden()
    await press('e')
    const field = page.getByLabel('Filter schedules')
    await field.click()
    await page.keyboard.type('a/b')
    await expect(field).toHaveValue('a/b')
    await expect(search(page)).toBeHidden()
  })

  test('finds a pipeline, its form and its runs', async ({ page, api, server }) => {
    api.db.pipelines.push(listedPipeline({ name: 'clashing_orders', folder: 'sales', run_path: null }))
    await open(page, '/settings', server)
    await expect(rail(page).getByLabel('1 active')).toBeVisible()
    await page.keyboard.press('Control+k')
    await search(page).fill('ORDERS')
    // No form for the one that has no run route.
    await expect(results(page)).toHaveText([/^orders_syncsales\/$/, /^clashing_orderssales\/$/, /^Run orders_syncsales$/, /^orders_sync · .*running$/, /^orders_sync · .*failed$/])
    await results(page).filter({ hasText: 'Run orders_sync' }).click()
    await expect(page.getByRole('dialog', { name: 'Run orders_sync' })).toBeVisible()
    await expect.poll(() => address(page)).toBe('/pipelines/orders_sync/run')
  })

  test('finds a run by its ID, first, and opens it over the page', async ({ page, server }) => {
    await open(page, '/schedules', server)
    await titled(page, 'Schedules')
    await page.keyboard.press('/')
    await search(page).fill('e-done-0002')
    await expect(results(page)).toHaveCount(1)
    await page.keyboard.press('Enter')
    await expect(page.getByRole('dialog', { name: 'orders_sync' })).toBeVisible()
    await expect.poll(() => address(page)).toBe('/schedules?run=e-done-0002')
  })

  for (const id of ['0b9f7a52-1c1d-4b7e-9a55-6f0c2f3d9e11', 'sched-Nightly_eu-1a2b3c4d', 'dlq-0123456789ab'])
    test(`opens a run older than the list by its whole ID, ${id}`, async ({ page, api, server }) => {
      api.db.stats.set(id, stats(execution({ execution_id: id, pipeline_name: 'long_ago' })))
      await open(page, '/errors', server)
      await titled(page, 'Errors')
      await page.keyboard.press('Control+k')
      await search(page).fill(id.slice(0, -1))
      await expect(results(page)).toHaveCount(0)
      await expect(page.getByRole('listbox', { name: 'Results' })).toContainText(`Nothing matches “${id.slice(0, -1)}”`)
      // Nothing to choose, nothing to open.
      await page.keyboard.press('ArrowDown')
      await page.keyboard.press('Enter')
      await expect(search(page)).toBeVisible()
      await search(page).fill(` ${id} `)
      await expect(results(page)).toHaveText([`Open execution ${id}`])
      await page.keyboard.press('Enter')
      await expect.poll(() => address(page)).toBe(`/errors?run=${id}`)
      await expect.poll(() => api.sent('GET', new RegExp(`^/executions/${id}/stats$`)).length).toBeGreaterThan(0)
    })

  test('keeps the chosen run while newer ones push it off the list', async ({ page, api, server }) => {
    api.db.executions = [1, 2, 3, 4, 5].map((n) => execution({ execution_id: `run-${n}`, pipeline_name: `p${n}`, created_at: ago(n) }))
    await open(page, '/settings', server)
    await expect(rail(page).getByLabel('5 active')).toBeVisible()
    await expect.poll(() => api.streams!.length).toBe(1)
    await page.keyboard.press('Control+k')
    await expect(search(page)).toBeFocused()
    for (let i = 0; i < 13; i++) await page.keyboard.press('ArrowDown')
    await expect(chosen(page)).toContainText('p5')
    const { runtime_params: _, ...newer } = execution({ execution_id: 'run-new', pipeline_name: 'newest', created_at: ago(0) })
    api.streams![0].send('executions', [newer])
    await expect(results(page).filter({ hasText: 'newest' })).toBeVisible()
    await expect(chosen(page)).toContainText('p5')
    await page.keyboard.press('Enter')
    await expect.poll(() => address(page)).toBe('/settings?run=run-5')
  })

  test('opens the guide, and gives the focus back when it is left', async ({ page, server }) => {
    await open(page, '/settings', server)
    const at = page.getByRole('button', { name: 'Test connection' })
    await at.focus()
    await page.keyboard.press('Control+k')
    await expect(search(page)).toBeFocused()
    await page.keyboard.press('Escape')
    await expect(at).toBeFocused()
    await page.keyboard.press('Control+k')
    await search(page).fill('guide')
    await page.keyboard.press('Enter')
    const menu = page.getByRole('dialog', { name: 'What do you want to do?' })
    await expect(menu).toBeVisible()
    await page.keyboard.press('Escape')
    await expect(menu).toBeHidden()
  })

  test('its field takes the focus from a click on the picture beside it', async ({ page, server }) => {
    await open(page, '/settings', server)
    await page.getByRole('button', { name: 'Search (Ctrl K)' }).click()
    await expect(search(page)).toBeFocused()
    await search(page).blur()
    await page.getByRole('dialog', { name: 'Search' }).getByRole('group').filter({ hasNotText: 'Esc' }).locator('svg').click()
    await expect(search(page)).toBeFocused()
  })
})

test.describe('the messages', () => {
  test('each stays its time, a failure longer, and any can be dismissed', async ({ page, api, server }) => {
    await page.clock.install()
    await open(page, '/executions?run=e-run-0001', server)
    const panel = page.getByRole('dialog', { name: 'orders_sync' })
    const pause = panel.getByRole('button', { name: 'Pause', exact: true })
    const heal = api.fail('POST', /\/pause$/, 409, { detail: 'It is being planned' })
    await pause.click()
    const refused = toast(page).getByText('It is being planned (409)')
    await expect(refused).toBeVisible()
    heal()
    await pause.click()
    const done = toast(page).getByText(/paused/i)
    // The first is still there beside it.
    await expect(done).toBeVisible()
    await expect(refused).toBeVisible()
    const first = toast(page).getByRole('dialog', { name: 'It is being planned (409)' })
    // Its button is there for a reader who is at it.
    await first.hover()
    await first.getByRole('button', { name: 'Dismiss' }).click()
    await expect(refused).toBeHidden()
    await expect(done).toBeVisible()
    // Not while the pointer or the focus is on them.
    await page.mouse.move(10, 10)
    await panel.getByRole('tab', { name: 'Overview' }).click()
    await page.clock.runFor(6000)
    await expect(done).toBeHidden()
  })
})

test('a message with a link stays until it is closed, or its link is followed', async ({ page, server }) => {
  await page.clock.install()
  await open(page, '/pipelines/orders_sync/run', server)
  const form = page.getByRole('dialog', { name: 'Run orders_sync' })
  const start = async () => {
    await pick(page, form.getByLabel(/^region/), 'eu')
    await form.getByRole('button', { name: 'Next: when and how' }).click()
    await form.getByRole('button', { name: 'Next: check and start' }).click()
    await form.getByRole('button', { name: 'Start orders_sync' }).click()
    await expect(toast(page)).toContainText('orders_sync started.')
    await expect(form).toBeHidden()
    await page.clock.runFor(60_000)
    await expect(toast(page)).toContainText('orders_sync started.')
  }
  await start()
  await toast(page).getByLabel('Dismiss').click()
  await expect(toast(page)).not.toContainText('orders_sync started.')

  await page.getByRole('button', { name: 'Open all folders' }).click()
  await page.getByRole('link', { name: 'Run orders_sync' }).click()
  await start()
  await toast(page).getByRole('link', { name: 'Open the run' }).click()
  await expect(page.getByRole('dialog', { name: 'orders_sync', exact: true })).toBeVisible()
  await expect(toast(page)).not.toContainText('orders_sync started.')
})

test.describe('the side panel', () => {
  const panel = (page: Page) => page.getByRole('dialog', { name: 'orders_sync' })
  const handle = (page: Page) => page.getByRole('separator', { name: 'Resize panel' })
  const width = (page: Page) => handle(page).getAttribute('aria-valuenow').then(Number)
  const still = (drawer: Locator) => drawer.evaluate((d) => Promise.all(d.getAnimations().map((a) => a.finished)).then(() => undefined))

  test('is resized with the keys, further with Shift, between its two ends', async ({ page, server }) => {
    await open(page, '/executions?run=e-run-0001', server)
    // The panel takes the focus as it opens: before that, it would take it from the handle.
    await expect(panel(page).getByRole('button', { name: 'Close', exact: true })).toBeFocused()
    await handle(page).focus()
    const least = (await handle(page).getAttribute('aria-valuemin'))!
    expect(Number(least)).toBeLessThan(720)
    await page.keyboard.press('Shift+ArrowLeft')
    await expect(handle(page)).toHaveAttribute('aria-valuenow', '820')
    await page.keyboard.press('ArrowRight')
    await expect(handle(page)).toHaveAttribute('aria-valuenow', '800')
    await page.keyboard.press('a')
    await expect(handle(page)).toHaveAttribute('aria-valuenow', '800')
    await page.keyboard.press('Home')
    await expect(handle(page)).toHaveAttribute('aria-valuenow', least)
    await page.keyboard.press('ArrowRight')
    await expect(handle(page)).toHaveAttribute('aria-valuenow', least)
    await page.keyboard.press('End')
    await expect(handle(page)).toHaveAttribute('aria-valuenow', String(1280 - 64))
    await expect.poll(() => panel(page).evaluate((d) => Math.round(d.getBoundingClientRect().width))).toBe(1280 - 64)
  })

  test('takes no width from a press that does not move, nor from the other button', async ({ page, server }) => {
    await open(page, '/executions?run=e-run-0001', server)
    await still(panel(page))
    const x = await panel(page).evaluate((d) => d.getBoundingClientRect().left)
    await page.mouse.move(x, 300)
    await page.mouse.down()
    await page.mouse.move(x, 340)
    await page.mouse.up()
    expect(await width(page)).toBe(720)
    expect(await page.evaluate(() => localStorage.getItem('reflowfy.drawer'))).toBeNull()
    await page.mouse.move(x, 300)
    await page.mouse.down({ button: 'right' })
    await page.mouse.move(x - 200, 300)
    await page.mouse.up({ button: 'right' })
    expect(await width(page)).toBe(720)
  })

  test('closed in the middle of a drag, it opens as wide as it had become', async ({ page, server }) => {
    await open(page, '/executions?run=e-run-0001', server)
    await still(panel(page))
    const x = await panel(page).evaluate((d) => d.getBoundingClientRect().left)
    await page.mouse.move(x, 300)
    await page.mouse.down()
    await page.mouse.move(x - 100, 300, { steps: 4 })
    await expect(handle(page)).toHaveAttribute('aria-valuenow', '820')
    await page.keyboard.press('Escape')
    await expect(panel(page)).toBeHidden()
    await page.mouse.up()
    await page.getByRole('table').getByRole('row').nth(1).getByRole('cell').first().click()
    await expect(handle(page)).toHaveAttribute('aria-valuenow', '820')
  })

  test('has its own width where the saved one cannot be read', async ({ page, server }) => {
    await page.addInitScript(() => localStorage.setItem('reflowfy.drawer', '{oops'))
    await open(page, '/executions?run=e-run-0001', server)
    await expect(handle(page)).toHaveAttribute('aria-valuenow', '720')
  })

  test('asks before it throws away what was typed', async ({ page, api, server }) => {
    await open(page, '/pipelines/orders_sync/run', server)
    const form = page.getByRole('dialog', { name: 'Run orders_sync' })
    const ask = page.getByRole('dialog', { name: 'Discard what you typed?' })
    const limit = form.getByRole('textbox', { name: 'limit' }).or(form.getByRole('spinbutton', { name: 'limit' }))
    await limit.fill('7')
    await form.getByRole('button', { name: 'Close', exact: true }).click()
    await ask.getByRole('button', { name: 'Keep editing' }).click()
    await expect(ask).toBeHidden()
    await expect(limit).toHaveValue('7')

    await page.keyboard.press('Escape')
    await expect(ask).toBeVisible()
    // Leaving the question is not leaving the form.
    await page.keyboard.press('Escape')
    await expect(ask).toBeHidden()
    await expect(limit).toHaveValue('7')

    await form.getByRole('button', { name: 'Close', exact: true }).click()
    await ask.getByRole('button', { name: 'Discard' }).click()
    await expect(form).toBeHidden()
    expect(api.sent('POST', /run$/)).toHaveLength(0)
  })
})

test.describe('copying', () => {
  const RUN = '/executions?run=e-done-0002'
  const copy = (page: Page) => page.getByRole('dialog', { name: 'orders_sync' }).locator('button.copy').last()

  test('works on a plain http address, where the page has no clipboard', async ({ page, api, context, server }) => {
    await context.grantPermissions(['clipboard-read', 'clipboard-write'], { origin: new URL(server.url).origin })
    await page.goto(`${server.url.replace('127.0.0.1', 'console.example')}#${RUN}`)
    await expect(copy(page)).toBeVisible()
    expect(await page.evaluate(() => 'clipboard' in navigator)).toBe(false)
    await copy(page).click()
    await expect(copy(page)).toHaveAccessibleName('Copied')
    await expect(copy(page)).toBeFocused()
    expect(api.calls.length).toBeGreaterThan(0)

    const reader = await context.newPage()
    await reader.goto(server.url)
    expect(await reader.evaluate(() => navigator.clipboard.readText())).toBe('e-done-0002')
  })

  test('falls back where the clipboard is refused, and says so when nothing worked', async ({ page, server }) => {
    await page.addInitScript(() => {
      navigator.clipboard.writeText = () => Promise.reject(new DOMException('denied', 'NotAllowedError'))
      const command = document.execCommand.bind(document)
      document.execCommand = (name: string) => {
        const mode = (window as { copying?: string }).copying
        if (mode === 'throws') throw new Error('no copy command')
        return mode !== 'refused' && command(name)
      }
    })
    await open(page, RUN, server)
    await copy(page).click()
    await expect(copy(page)).toHaveAccessibleName('Copied')
    for (const mode of ['refused', 'throws']) {
      await page.reload()
      await page.evaluate((m) => ((window as { copying?: string }).copying = m), mode)
      await copy(page).click()
      await expect(copy(page)).toHaveAccessibleName('Could not copy')
      // The field it copied from is gone.
      await expect(page.locator('body > textarea')).toHaveCount(0)
    }
  })
})

test.describe('what the deployment has on', () => {
  const ranges = (page: Page) => page.getByRole('group', { name: 'Time range' })

  test('without history only a day of errors is offered, and why', async ({ page, server }) => {
    await open(page, '/errors', server)
    await expect(ranges(page).getByRole('button', { name: '24 h' })).toHaveAttribute('aria-pressed', 'true')
    for (const name of ['7 days', '30 days']) {
      await expect(ranges(page).getByRole('button', { name })).toBeDisabled()
      await expect(ranges(page).getByRole('button', { name })).toHaveAttribute('title', 'Older than Postgres keeps finished runs: needs ClickHouse history')
    }
    await expect(page.getByText(/synced \d+ s ago/)).toBeHidden()
    await expect(page.getByRole('main')).toContainText('Showing the last 24 hours, which is what Postgres still holds.')
  })

  test('with a week of history, a week is, and how far behind it is', async ({ page, api, server }) => {
    api.db.history = history({ status: historyStatus({ max_range_days: 7, streams: [{ stream: 'jobs', synced_until: ago(1), last_copied_at: ago(1), lag_seconds: 90, pending_rows: 3 }] }) })
    await open(page, '/errors', server)
    await expect(ranges(page).getByRole('button', { name: '30 days' })).toBeDisabled()
    await expect(ranges(page).getByRole('button', { name: '30 days' })).toHaveAttribute('title', 'This deployment keeps 7 days of history')
    await expect(page.getByText(/synced (9|1\d)\d s ago/)).toBeVisible()
    await ranges(page).getByRole('button', { name: '7 days' }).click()
    await expect(ranges(page).getByRole('button', { name: '7 days' })).toHaveAttribute('aria-pressed', 'true')
    const days = () => api.sent('GET', /^\/analytics\/errors$/).map((c) => Math.round((Date.now() - Date.parse(c.query.from)) / 86_400_000))
    await expect.poll(days).toContain(7)
  })
})

test.describe('the logs', () => {
  const JOB = '/executions?run=e-done-0002&view=jobs&job=j-f1'
  const job = (page: Page) => page.getByRole('dialog', { name: /^Job / })

  test('of a job are opened in the Kibana the deployment names, for the job or its whole run', async ({ page, api, server }) => {
    api.db.config!.kibana_url = 'https://kibana.example'
    api.db.jobs.set('e-done-0002', [jobRow({ job_id: 'j-f1', execution_id: 'e-done-0002', state: 'failed' })])
    await open(page, JOB, server)
    const link = job(page).getByRole('link', { name: 'View logs' })
    await expect(link).toHaveAttribute('href', /^https:\/\/kibana\.example\/.*j-f1/)
    await expect(link).toHaveAttribute('target', '_blank')
    await job(page).getByRole('button', { name: 'Choose which logs' }).click()
    await expect(page.getByRole('menuitem', { name: /^This job/ })).toHaveAttribute('href', /j-f1/)
    const whole = page.getByRole('menuitem', { name: /^The whole execution/ })
    await expect(whole).toHaveAttribute('href', /e-done-0002/)
    await expect(whole).not.toHaveAttribute('href', /j-f1/)
  })

  test('without a Kibana the button says how to name one', async ({ page, api, server }) => {
    api.db.jobs.set('e-done-0002', [jobRow({ job_id: 'j-f1', execution_id: 'e-done-0002', state: 'failed' })])
    await open(page, JOB, server)
    await job(page).getByRole('button', { name: 'View logs' }).click()
    await expect(page.getByText('The console does not know where your logs are.')).toBeVisible()
    await expect(page.getByText('observability.kibanaUrl')).toBeVisible()
  })

  test('of a job whose time is not known cannot be looked up, and it says so', async ({ page, api, server }) => {
    api.db.config!.kibana_url = 'https://kibana.example'
    api.db.jobs.set('e-done-0002', [jobRow({ job_id: 'j-f1', execution_id: 'e-done-0002', state: 'failed', created_at: null })])
    await open(page, JOB, server)
    await job(page).getByRole('button', { name: 'View logs' }).click()
    await expect(page.getByText('The time this job was created is not known')).toBeVisible()
  })

  for (const kibana of ['https://kibana.example', null])
    test(`of a run only the history holds are ${kibana ? 'linked' : 'not offered without a Kibana'}`, async ({ page, api, server }) => {
      api.db.config!.kibana_url = kibana
      api.db.history = history({ runs: { 'e-hist-1': purgedRun() } })
      await open(page, '/executions?run=e-hist-1', server)
      await expect(page.getByRole('dialog')).toContainText('Shown from history.')
      const link = page.getByRole('dialog').getByRole('link', { name: 'View logs in Kibana' })
      if (kibana) await expect(link).toHaveAttribute('href', /^https:\/\/kibana\.example\/.*e-hist-1/)
      else await expect(link).toHaveCount(0)
    })
})

test('what of the project did not load is listed where its pipelines are', async ({ page, api, server }) => {
  await page.clock.install()
  api.db.problems = ['pipelines/broken.py: SyntaxError: invalid syntax (line 3)']
  await open(page, '/pipelines', server)
  const alert = page.getByRole('main').getByRole('alert')
  await expect(alert).toContainText('One problem in the project’s files.')
  await expect(alert.getByRole('listitem')).toHaveText(api.db.problems)
  api.db.problems.push('orders_sync: two classes have this name')
  await page.clock.runFor(15_000)
  await expect(alert).toContainText('2 problems in the project’s files.')
  await expect(alert.getByRole('listitem')).toHaveCount(2)
  api.db.problems = []
  await page.clock.runFor(15_000)
  await expect(alert).toBeHidden()
})

test.describe('a number past what JavaScript counts to', () => {
  test('is shown as the API sent it', async ({ page, api, server }) => {
    await open(page, '/executions?run=e-run-0001&view=params', server)
    const params = page.getByRole('region', { name: 'Runtime parameters' })
    await expect(params).toContainText('"region": "eu"')
    await expect.poll(() => api.streams!.at(-1)?.execution).toBe('e-run-0001')
    const event = stats(execution({ execution_id: 'e-run-0001' }), { runtime_params: { id: 'BIG', note: '1234567890123456789', n: 5, ratio: 0.25 } })
    api.streams!.at(-1)!.raw(`event: execution\ndata: ${JSON.stringify(event).replace('"BIG"', '1234567890123456789')}\n\n`)
    await expect(params).toContainText('"id": 1234567890123456789,')
    await expect(params).toContainText('"note": "1234567890123456789"')
    await expect(params).toContainText('"n": 5')
  })

  test('is sent as it was typed, and one past any number is refused', async ({ page, api, server }) => {
    await open(page, '/pipelines/orders_sync/run', server)
    const form = page.getByRole('dialog', { name: 'Run orders_sync' })
    await pick(page, form.getByRole('combobox', { name: /^region/ }), 'eu')
    const filters = form.getByRole('textbox', { name: /^filters/ })
    await filters.fill('{"id": 1e999}')
    await form.getByRole('button', { name: 'Next: when and how' }).click()
    await expect(filters).toHaveAttribute('aria-invalid', 'true')
    await filters.fill('{"id": 1234567890123456789, "as": "1234567890123456789", "ratio": 1.5, "n": 7}')
    await form.getByRole('button', { name: 'Next: when and how' }).click()
    await form.getByRole('button', { name: 'Next: check and start' }).click()
    await form.getByRole('button', { name: 'Start orders_sync' }).click()
    await expect(toast(page)).toContainText('orders_sync started.')
    const [run] = api.sent('POST', /\/orders_sync\/run$/)
    const sent = `${run.text ?? ''} ${JSON.stringify(run.query)}`.replaceAll('\\', '')
    expect(sent).toContain('"id":1234567890123456789,"as":"1234567890123456789","ratio":1.5,"n":7')
  })
})

test('a limit that is not set is said to be none', async ({ page, api, server }) => {
  api.db.executions[0].rate_limit = 60
  await open(page, '/executions?run=e-run-0001&view=params', server)
  const plan = page.getByRole('region', { name: 'Plan and limits' })
  await expect(plan).toContainText('Job rate limit60 jobs / min')
  await expect(plan).toContainText('Record rate limitNone')
})

test.describe('the guide', () => {
  const card = (page: Page) => page.locator('.guide-card')
  const next = (page: Page) => card(page).getByRole('button', { name: /^(Next|Do it for me)$/ })
  async function lesson(page: Page, name: RegExp) {
    await rail(page).getByRole('button', { name: 'Guide' }).click()
    await page.getByRole('dialog').getByRole('button', { name }).click()
  }

  test('is offered once in a browser', async ({ page, server }) => {
    await open(page, '/', server)
    await page.getByRole('button', { name: 'No thanks' }).click()
    await expect(page.getByText('New here?')).toBeHidden()
    await page.reload()
    await titled(page, 'Overview')
    await expect(page.getByRole('main').getByRole('heading', { name: 'Overview' })).toBeVisible()
    await expect(page.getByText('New here?')).toBeHidden()
  })

  test('its menu is closed by its button', async ({ page, server }) => {
    await open(page, '/settings', server)
    await rail(page).getByRole('button', { name: 'Guide' }).click()
    const menu = page.getByRole('dialog', { name: 'What do you want to do?' })
    await menu.getByRole('button', { name: 'Close' }).click()
    await expect(menu).toBeHidden()
  })

  test('its menu goes when the search opens a page', async ({ page, server }) => {
    await open(page, '/settings', server)
    await rail(page).getByRole('button', { name: 'Guide' }).click()
    await expect(page.getByRole('dialog', { name: 'What do you want to do?' })).toBeVisible()
    await page.keyboard.press('Control+k')
    await search(page).fill('system')
    await page.keyboard.press('Enter')
    await titled(page, 'System')
    await expect(page.getByRole('dialog')).toHaveCount(0)
  })

  for (const name of ['Find your way around', 'Pause, cancel'])
    test(`"${name}" from the keyboard has the focus at each step`, async ({ page, server }) => {
      await open(page, '/', server)
      await rail(page).getByRole('button', { name: 'Guide' }).press('Enter')
      await page.getByRole('dialog').getByRole('button', { name: new RegExp(`^${name}`) }).press('Enter')
      for (const n of [1, 2]) {
        await expect(card(page)).toContainText(`${n} of `)
        // Whatever the step before had open is gone by now, and has given the focus back.
        await expect(page.locator('[data-slot=dialog-content], [data-slot=sheet-content][data-closed]')).toHaveCount(0)
        await expect(page.locator('.guide-spot')).toBeVisible()
        await expect(card(page).getByRole('heading')).toBeFocused()
        await next(page).press('Enter')
      }
    })

  test('goes back a step, and is left with Escape or its button', async ({ page, server }) => {
    await open(page, '/', server)
    await lesson(page, /^Find your way around/)
    await expect(card(page)).toContainText('1 of 5')
    await expect(card(page).getByRole('button', { name: 'Back' })).toBeHidden()
    await next(page).click()
    await expect(card(page)).toContainText('2 of 5')
    await card(page).getByRole('button', { name: 'Back' }).click()
    await expect(card(page)).toContainText('1 of 5')
    await page.keyboard.press('Escape')
    await expect(card(page)).toBeHidden()
    await lesson(page, /^Find your way around/)
    await card(page).getByRole('button', { name: 'Close the guide' }).click()
    await expect(card(page)).toBeHidden()
  })

  test('says so when the reader wanders off, and leads back', async ({ page, server }) => {
    await open(page, '/', server)
    await lesson(page, /^Pause, cancel/)
    await expect(card(page)).toContainText('Stop a run that is going')
    await next(page).click()
    await expect(card(page)).toContainText('Hold a schedule')
    await titled(page, 'Schedules')
    await rail(page).getByRole('link', { name: 'Settings' }).click()
    await expect(card(page)).toContainText('You have left the page this step is about.')
    await expect(page.locator('.guide-spot')).toBeHidden()
    await card(page).getByRole('button', { name: 'Take me back' }).click()
    await titled(page, 'Schedules')
    await expect(card(page)).toContainText('Pause one here and say why')
  })

  test('does only what a reader could, and starts nothing', async ({ page, api, server }) => {
    await open(page, '/', server)
    await lesson(page, /^Run a pipeline/)
    for (let i = 1; i <= 3; i++) {
      await expect(card(page)).toContainText(`${i} of 4`)
      await next(page).click()
    }
    await expect(card(page)).toContainText('Start runs it for real on this deployment, so the guide leaves that to you.')
    await card(page).getByRole('button', { name: 'Finish' }).click()
    await expect(page.getByRole('button', { name: /^Run a pipeline.*Done$/ })).toBeVisible()
    expect(api.calls.filter((c) => c.method !== 'GET')).toEqual([])
  })

  test('follows the reader who selects the Errors tab, and stands beside a long list of errors', async ({ page, api, server }) => {
    api.db.errors.set('e-done-0002', Array.from({ length: 12 }, (_, i) => errorGroup({ error_type: `Error${i}`, count: 1 })))
    await open(page, '/', server)
    await lesson(page, /^Find out why a run failed/)
    for (const i of [1, 2, 3]) {
      await expect(card(page)).toContainText(`${i} of 6`)
      await next(page).click()
    }
    await expect(card(page)).toContainText('Select the Errors tab.')
    await page.getByRole('dialog').getByRole('tab', { name: /^Errors/ }).click()
    await expect(card(page)).toContainText('Read the message')
    await expect(page.getByRole('dialog', { name: 'orders_sync' })).toContainText('Error11')
    await expect(card(page)).toBeInViewport({ ratio: 1 })
    const [a, b] = [(await card(page).boundingBox())!, (await page.getByRole('dialog', { name: 'orders_sync' }).boundingBox())!]
    expect(a.x + a.width).toBeLessThanOrEqual(b.x + 24)
  })

  test.describe('on a deployment with nothing in it', () => {
    test.use({ seed: false })
    const lessons: [RegExp, number, string][] = [
      [/^Find out why a run failed/, 3, 'No run has failed recently, so there is none to open.'],
      [/^Run a pipeline/, 2, 'This deployment has no pipelines yet.'],
      [/^Pause, cancel/, 1, 'Nothing is running now.'],
    ]
    for (const [name, step, says] of lessons)
      test(`"${says}" is said in place of pointing at nothing`, async ({ page, server }) => {
        await open(page, '/', server)
        await expect(rail(page)).toContainText('Live')
        await lesson(page, name)
        for (let i = 1; i < step; i++) {
          await expect(card(page)).toContainText(`${i} of `)
          await next(page).click()
        }
        await expect(card(page)).toContainText(says)
        await expect(page.locator('.guide-spot')).toBeHidden()
      })
  })
})
