import type { Locator, Page } from '@playwright/test'
import type { ParameterInfo } from '../../../src/api/schema'
import { parseTyped, TypedNumber } from '../../../src/lib/exactJson'
import { ago, archivedRow, execution, listedPipeline, stats, systemHealth, type FakeApi } from '../../fake/api'
import { expect, open, openPipelines, pick, test, titled, toast } from '../fixtures'

const press = (page: Page, name: string | RegExp) => page.getByRole('button', { name }).click()
const next = (page: Page) => press(page, 'Next: when and how')
const check = (page: Page) => press(page, 'Next: check and start')
/** The step that is open, and what a closed one says it holds. */
const step = (page: Page) => page.locator('.arch-steps [aria-current="step"]')
const said = (page: Page, name: string) => page.getByRole('listitem').filter({ has: page.getByRole('heading', { name, exact: true }) }).locator('.arch-said')
const curl = (page: Page) => page.getByLabel('The same request with curl')
const field = (page: Page, name: string) => page.locator(`#p-${name}`)
/** What a list of choices shows as chosen. */
const chosen = (page: Page, name: string) => field(page, name).locator('[data-slot="select-value"]')
const records = (page: Page) => page.getByLabel(/^records/)
const runs = (api: FakeApi) => api.sent('POST', /^\/pipelines\/.*\/run$/)
const queued = (api: FakeApi) => api.sent('POST', /^\/dlq\/schedule$/)

/** A parameter as the API lists it, optional and without a default unless `over` says. */
const param = (name: string, type: string, over: Partial<ParameterInfo> = {}): ParameterInfo => ({ name, type, required: false, description: '', ...over })

/** `plain`, a pull pipeline with these parameters, next to the seeded ones. */
function plain(api: FakeApi, parameters: ParameterInfo[], over: Parameters<typeof listedPipeline>[0] = {}) {
  api.db.pipelines.push(listedPipeline({ name: 'plain', parameters, ...over }))
}

/** The seeded run `e-run-0001`, started with these params. */
const ranWith = (api: FakeApi, runtime_params: Record<string, unknown>) => {
  api.db.executions[0].pipeline_name = 'plain'
  api.db.stats.set('e-run-0001', stats(api.db.executions[0], { runtime_params }))
}

test.describe('Parameters', () => {
  test('each type is sent as it was typed: lists and objects in the body, the rest in the query', async ({ page, api, server }) => {
    plain(api, [
      param('word', 'string', { required: true, description: 'Any text' }),
      param('count', 'integer', { description: 'How many' }),
      param('share', 'number', { description: 'How much' }),
      param('day', 'string', { format: 'date' }),
      param('dry_run', 'boolean', { default: false, description: 'Send nothing' }),
      param('strict', 'boolean'),
      param('level', 'string', { choices: ['low', 'high'] }),
      param('tags', 'array', { description: 'Tags to stamp' }),
      param('filters', 'object'),
    ])
    await open(page, '/pipelines/plain/run', server)
    await titled(page, 'Run plain')
    await expect(field(page, 'count')).toHaveAttribute('inputmode', 'numeric')
    await expect(field(page, 'count')).toHaveAccessibleDescription('How many (int)')
    await expect(field(page, 'share')).toHaveAttribute('inputmode', 'decimal')
    await expect(field(page, 'share')).toHaveAccessibleDescription('How much (float)')
    await expect(field(page, 'tags')).toHaveAccessibleDescription(/Commas or new lines between the items/)
    // Neither was chosen, and "not set" is not false.
    await expect(chosen(page, 'strict')).toHaveText('Not set')
    await expect(chosen(page, 'level')).toHaveText('Not set')

    await field(page, 'word').fill('hi there')
    await field(page, 'count').fill('-12')
    await field(page, 'share').fill('0.25')
    await field(page, 'day').fill('2026-02-03')
    await page.getByRole('checkbox', { name: 'Send nothing' }).check()
    await pick(page, field(page, 'strict'), 'false')
    await pick(page, field(page, 'level'), 'high')
    await field(page, 'tags').fill('hot, "7", 8, ')
    await field(page, 'filters').fill('{"vip": true}')
    await next(page)
    await expect(said(page, 'Parameters')).toHaveText('word=hi there · count=-12 · share=0.25 · day=2026-02-03 · dry_run=true · strict=false · level=high · tags=["hot","7",8] · filters={"vip":true}')
    await check(page)
    await press(page, 'Start plain')
    await expect(toast(page)).toContainText('plain started.')
    expect(runs(api)).toHaveLength(1)
    const [sent] = runs(api)
    expect(sent.query).toEqual({ word: 'hi there', count: '-12', share: '0.25', day: '2026-02-03', dry_run: 'true', strict: 'false', level: 'high' })
    expect(sent.body).toEqual({ tags: ['hot', '7', 8], filters: { vip: true } })
  })

  test('what is optional and was not given is not sent', async ({ page, api, server }) => {
    plain(api, [param('word', 'string'), param('strict', 'boolean'), param('level', 'string', { choices: ['low'] }), param('tags', 'array')])
    await open(page, '/pipelines/plain/run', server)
    await next(page)
    await expect(said(page, 'Parameters')).toHaveText('Defaults')
    await check(page)
    await press(page, 'Start plain')
    await expect(toast(page)).toContainText('plain started.')
    expect(runs(api)[0].query).toEqual({})
    expect(runs(api)[0].text).toBe('{}')
  })

  test('defaults fill the fields, and an emptied one goes back to its default', async ({ page, api, server }) => {
    plain(api, [
      param('count', 'integer', { default: 30 }),
      param('tags', 'array', { default: ['a', 'b'] }),
      param('level', 'integer', { default: 2, choices: [1, 2] }),
      param('loud', 'boolean', { default: true, description: 'Say more' }),
      // A credential's default is masked, and a mask must never be sent as one.
      param('password', 'string', { default: '***' }),
    ])
    await open(page, '/pipelines/plain/run', server)
    await expect(field(page, 'count')).toHaveValue('30')
    await expect(field(page, 'tags')).toHaveValue('["a","b"]')
    await expect(chosen(page, 'level')).toHaveText('2')
    await expect(page.getByRole('checkbox', { name: 'Say more' })).toBeChecked()
    await expect(field(page, 'password')).toHaveValue('')
    await expect(field(page, 'password')).not.toHaveAttribute('placeholder')
    await field(page, 'count').fill('')
    await expect(field(page, 'count')).toHaveAttribute('placeholder', 'Default: 30')
    await field(page, 'tags').fill('')
    await expect(field(page, 'tags')).toHaveAttribute('placeholder', 'Default: ["a","b"]')
    await next(page)
    await expect(said(page, 'Parameters')).toHaveText('level=2 · loud=true')
  })

  test('says what is wrong with each field, and stays at the first one until it is right', async ({ page, api, server }) => {
    plain(api, [
      param('word', 'string', { required: true }),
      param('level', 'string', { required: true, choices: ['low', 'high'] }),
      param('count', 'integer'),
      param('share', 'number'),
      param('filters', 'object'),
      param('tags', 'array'),
    ])
    await open(page, '/pipelines/plain/run', server)
    await expect(chosen(page, 'level')).toHaveText('Choose…')
    await field(page, 'count').fill('1.5')
    await field(page, 'share').fill('lots')
    await field(page, 'filters').fill('[1]')
    await field(page, 'tags').fill('["a", "b"')
    // Nothing is said before the first try.
    await expect(field(page, 'word')).toHaveAttribute('aria-invalid', 'false')
    await next(page)
    await expect(field(page, 'word')).toBeFocused()
    const wrong = {
      word: 'word is required.',
      level: 'level is required.',
      count: 'Enter a whole number, e.g. 5000.',
      share: 'Enter a number, e.g. 2.5.',
      filters: 'Enter a JSON object, e.g. {"region": "eu"}.',
      tags: 'Not a valid JSON list, e.g. ["a", "b"].',
    }
    for (const [name, text] of Object.entries(wrong)) {
      await expect(field(page, name)).toHaveAttribute('aria-invalid', 'true')
      await expect(field(page, name)).toHaveAccessibleDescription(text)
    }
    await field(page, 'filters').fill('{"a": ')
    await expect(field(page, 'filters')).toHaveAccessibleDescription(wrong.filters)
    await field(page, 'share').fill('1e400')
    await expect(field(page, 'share')).toHaveAccessibleDescription(wrong.share)

    await field(page, 'word').fill('x')
    await pick(page, field(page, 'level'), 'low')
    await expect(field(page, 'level')).toHaveAttribute('aria-invalid', 'false')
    await field(page, 'count').fill('2')
    await field(page, 'share').fill('2.5')
    await field(page, 'filters').fill('{}')
    await field(page, 'tags').fill('["a"]')
    await next(page)
    await expect(step(page)).toContainText('When and how')
    expect(runs(api)).toHaveLength(0)
  })

  test('a list is read as JSON or as items between commas', async ({ page, api, server }) => {
    plain(api, [param('tags', 'array')])
    await open(page, '/pipelines/plain/run', server)
    const reads: [string, string][] = [
      ['eu, us,', 'tags=["eu","us"]'],
      ['1, 2,', 'tags=[1,2]'],
      ['"1", "2"', 'tags=["1","2"]'],
      ['{"a":1},{"b":2}', 'tags=[{"a":1},{"b":2}]'],
      // JSON has a word for these, but in a list between commas they are words.
      ['true, null', 'tags=["true","null"]'],
      ['[true, null]', 'tags=[true,null]'],
    ]
    for (const [typed, read] of reads) {
      await field(page, 'tags').fill(typed)
      await next(page)
      await expect(said(page, 'Parameters')).toHaveText(read)
      await press(page, 'Change: Parameters')
      await expect(field(page, 'tags')).toHaveValue(typed)
    }
    await field(page, 'tags').fill('{"a":1},{"b"')
    await next(page)
    await expect(field(page, 'tags')).toHaveAccessibleDescription('Not a valid JSON list, e.g. ["a", "b"].')
  })

  test('a long list wraps, is counted, and hides neither the other parameters nor the button', async ({ page, api, server }) => {
    await page.setViewportSize({ width: 1366, height: 640 })
    const ids = Array.from({ length: 150 }, (_, i) => 29282 + i * 37)
    plain(api, [param('order_ids', 'array', { required: true }), param('filters', 'object'), param('region', 'string'), param('note', 'string'), param('source', 'string'), param('target', 'string')])
    await open(page, '/pipelines/plain/run', server)
    const list = field(page, 'order_ids')
    await list.fill(ids.join(','))
    await expect(list).toHaveAccessibleDescription(/150 items/)
    // Nothing of it is off to the side, and what is below is a scroll away.
    expect(await list.evaluate((e) => e.scrollWidth <= e.clientWidth)).toBe(true)
    const go = page.getByRole('button', { name: 'Next: when and how' })
    await expect(go).toBeInViewport({ ratio: 1 })
    // Going through the fields with Tab, none ends up under the button.
    for (const name of ['filters', 'region', 'note', 'source', 'target']) {
      await page.keyboard.press('Tab')
      const at = field(page, name)
      await expect(at).toBeFocused()
      const [box, button] = [(await at.boundingBox())!, (await go.boundingBox())!]
      expect(box.y + box.height).toBeLessThanOrEqual(button.y)
    }
    await field(page, 'region').fill('eu')
    const filters = { status: ['failed', 'cancelled', 'pending'], tenant: 'north' }
    await field(page, 'filters').fill(JSON.stringify(filters))
    await next(page)
    await expect(said(page, 'Parameters')).toHaveText('order_ids=150 items · filters=2 fields · region=eu')
    await check(page)
    await press(page, 'Show request')
    await expect(page.getByRole('button', { name: 'Start plain' })).toBeInViewport({ ratio: 1 })
    // Refused, it says so by the button, not under the long request.
    const undo = api.fail('POST', /\/run$/, 503, { detail: 'The manager is unavailable' })
    await press(page, 'Start plain')
    const refusal = page.getByRole('dialog').getByRole('alert')
    await expect(refusal).toContainText('The manager is unavailable')
    await expect(refusal).toBeInViewport({ ratio: 1 })
    undo()
    await press(page, 'Start plain')
    await expect(toast(page)).toContainText('plain started.')
    expect(runs(api).at(-1)!.body).toEqual({ order_ids: ids, filters })
  })

  test('a queued run that is refused says so by the button, from anywhere in a long form', async ({ page, api, server }) => {
    await page.setViewportSize({ width: 1366, height: 640 })
    plain(api, ['a', 'b', 'c', 'd'].map((name) => param(name, 'array')))
    await open(page, '/dlq', server)
    await press(page, 'Queue a run')
    await pick(page, page.getByLabel('Pipeline', { exact: true }), /plain/)
    await field(page, 'a').fill('1, 2')
    const queue = page.getByRole('button', { name: 'Queue run' })
    /** The field that has the focus is not under the button. */
    const clear = async (at: Locator) => {
      await expect(at).toBeFocused()
      const [box, button] = [(await at.boundingBox())!, (await queue.boundingBox())!]
      expect(box.y + box.height).toBeLessThanOrEqual(button.y)
    }
    // Something is wrong at the end of the form: it goes there, and the message is not in the way.
    await page.locator('#rate').fill('x')
    await field(page, 'a').focus()
    await queue.click()
    await clear(page.locator('#rate'))
    await page.locator('#rate').fill('')
    for (const id of ['record-rate', 'when']) {
      await page.locator(`#${id}`).focus()
      await clear(page.locator(`#${id}`))
    }
    await field(page, 'a').focus()
    api.fail('POST', /^\/dlq\/schedule$/, 503, { detail: 'The manager is unavailable' })
    await press(page, 'Queue run')
    const refusal = page.getByRole('dialog').getByRole('alert')
    await expect(refusal).toContainText('The manager is unavailable')
    await expect(refusal).toBeInViewport({ ratio: 1 })
  })

  for (const [where, address] of [['run panel', '/pipelines/enrich_users/run'], ['queue form', '/dlq']])
    test(`records pasted as one long line wrap in the ${where}, and what is under them stays in the panel`, async ({ page, server }) => {
      await open(page, address, server)
      if (where === 'queue form') {
        await press(page, 'Queue a run')
        await pick(page, page.getByLabel('Pipeline', { exact: true }), /enrich_users/)
      }
      await records(page).fill(JSON.stringify(Array.from({ length: 150 }, (_, i) => String(29282 + i * 37))))
      const edge = (await page.getByRole('dialog').boundingBox())!
      const strings = page.getByRole('button', { name: 'Insert example strings' })
      for (const at of [records(page), strings, field(page, 'ratio')]) {
        const box = (await at.boundingBox())!
        expect(box.x + box.width).toBeLessThanOrEqual(edge.x + edge.width)
      }
      await expect(page.getByRole('dialog')).toContainText('Pushes 150 strings.')
      await expect(strings).toBeInViewport({ ratio: 1 })
    })

  test('choices that read alike stay apart, and each is sent as it was declared', async ({ page, api, server }) => {
    plain(api, [
      param('level', 'string', { choices: ['auto', 1, '1', ''], default: 'auto' }),
      param('verify', 'boolean', { choices: [true, false, 'warn'], default: true }),
      param('sure', 'boolean', { choices: [true, false], required: true, description: 'Really' }),
    ])
    await open(page, '/pipelines/plain/run', server)
    await field(page, 'level').click()
    await expect(page.getByRole('option')).toHaveText(['auto', '1', '"1"', '""'])
    await page.getByRole('option', { name: '"1"' }).click()
    await pick(page, field(page, 'verify'), 'warn')
    // Two choices, true and false, are a checkbox.
    await expect(page.getByRole('checkbox', { name: 'Really' })).not.toBeChecked()
    // Queued they keep their type; a query is text whatever they are.
    await next(page)
    await press(page, 'Later')
    await check(page)
    await press(page, 'Queue run')
    await expect(toast(page)).toContainText('plain queued in the DLQ')
    expect(queued(api)[0].body).toMatchObject({ job_payload: { level: '1', verify: 'warn', sure: false } })
  })

  test('a whole number past 2^53 is sent with the digits that were typed', async ({ page, api, server }) => {
    api.db.pipelines.push(
      listedPipeline({ name: 'big', kind: 'push', records_per_job: 10, parameters: [param('records', 'array', { required: true }), param('after', 'integer'), param('ids', 'array')] }),
    )
    await open(page, '/pipelines/big/run', server)
    const typed = '[{"order_id":1234567890123456789,"note":"9007199254740993"},{"order_id":-9007199254740993}]'
    await records(page).fill(typed)
    await field(page, 'after').fill('9007199254740993')
    await field(page, 'ids').fill('9007199254740995, 7')
    await next(page)
    await check(page)
    await press(page, 'Show request')
    await expect(curl(page)).toContainText('"order_id": 1234567890123456789')
    await press(page, 'Start big')
    await expect(toast(page)).toContainText('big started.')
    expect(runs(api)[0].query.after).toBe('9007199254740993')
    expect(runs(api)[0].text).toBe(`{"ids":[9007199254740995,7],"records":${typed}}`)
  })

  test('a pipeline without parameters opens at the last step', async ({ page, api, server }) => {
    plain(api, [])
    await open(page, '/pipelines/plain/run', server)
    await expect(step(page)).toContainText('Ready to start')
    await expect(step(page)).toContainText('This pipeline takes no parameters. It starts right away')
    await expect(said(page, 'When and how')).toHaveText('Now · default mode · no rate limit')
    await expect(page.getByRole('heading', { name: 'Parameters' })).toHaveCount(0)
    await press(page, 'Start plain')
    await expect(toast(page)).toContainText('plain started.')
    // The route takes no body, so none is sent.
    expect(runs(api)[0].text).toBeNull()
  })
})

test.describe('Pushed records', () => {
  test('objects, strings and mixed values are pushed as they are', async ({ page, api, server }) => {
    await open(page, '/pipelines/enrich_users/run', server)
    await expect(records(page)).toHaveCount(1)
    await press(page, 'Insert example objects')
    await expect(page.getByText('Pushes 3 objects.')).toBeVisible()
    await press(page, 'Insert example strings')
    await expect(page.getByText('Pushes 3 strings.')).toBeVisible()
    const kinds: [string, string][] = [
      ['["a"]', 'Pushes 1 string.'],
      ['[{"id": 1}, {}, "a"]', 'Pushes 2 objects and 1 string.'],
      ['[null, null, [1], "a", 7, 1234567890123456789]', 'Pushes 2 nulls, 1 list, 1 string and 2 numbers.'],
      // Curly quotes, as a word processor writes them; those inside a string stay.
      ['[“29282” ,”34455”, "say “hi”"]', 'Pushes 3 strings.'],
    ]
    for (const [typed, pushes] of kinds) {
      await records(page).fill(typed)
      await expect(page.getByText(pushes)).toBeVisible()
    }
    await next(page)
    await expect(said(page, 'Records and parameters')).toHaveText('3 records · ratio=0.5')
    await check(page)
    await press(page, 'Start enrich_users')
    await expect(toast(page)).toContainText('enrich_users started.')
    expect(runs(api)[0].body).toEqual({ records: ['29282', '34455', 'say “hi”'] })
    expect(runs(api)[0].query).toEqual({ ratio: '0.5' })
  })

  test('says why records cannot be pushed', async ({ page, api, server }) => {
    await open(page, '/pipelines/enrich_users/run', server)
    await next(page)
    await expect(records(page)).toBeFocused()
    await expect(records(page)).toHaveAccessibleDescription(/Paste the records to push: a JSON list of objects or strings\./)
    const wrong: [string, RegExp][] = [
      ['nope', /Not valid JSON: /],
      ['["a" "b"]', /Not valid JSON: /],
      ['[{"total": 1e400}]', /1e400 is too large/],
      ['{"id": 1}', /records must be a JSON list/],
      ['[]', /records is empty: the API rejects an empty list\./],
    ]
    for (const [typed, why] of wrong) {
      await records(page).fill(typed)
      await expect(records(page)).toHaveAccessibleDescription(why)
      await next(page)
      await expect(records(page)).toBeFocused()
    }
    expect(runs(api)).toHaveLength(0)
  })

  test('says how many jobs they make', async ({ page, api, server }) => {
    const push = api.db.pipelines[1]
    Object.assign(push, { parameters: push.parameters.slice(0, 1), enable_duplicate_records: false, dedup_key: null })
    await open(page, '/pipelines/enrich_users/run', server)
    await records(page).fill(JSON.stringify(Array(51).fill('a')))
    await next(page)
    await check(page)
    await expect(step(page)).toContainText('51 records in 2 jobs. Records already sent are dropped.')
  })
})

test.describe('When and how', () => {
  test('both limits, the mode and the reason are sent, 0 lifting the pipeline’s own', async ({ page, api, server }) => {
    api.db.pipelines[0].record_rate_limit = 5000
    // A parameter of the pipeline's own called reason is not the run's reason.
    api.db.pipelines[0].parameters.push(param('reason', 'string'))
    await open(page, '/pipelines/orders_sync/run', server)
    await pick(page, field(page, 'region'), 'eu')
    await field(page, 'reason').fill('returned')
    await next(page)
    await expect(page.getByLabel(/^Job rate limit/)).toHaveAttribute('placeholder', 'Pipeline default: 120')
    await expect(page.getByLabel(/^Record rate limit/)).toHaveAttribute('placeholder', 'Pipeline default: 5,000')
    await page.getByLabel(/^Job rate limit/).fill('0')
    await page.getByLabel(/^Record rate limit/).fill('.5')
    const mode = page.getByRole('group', { name: 'Mode' })
    await mode.getByRole('button', { name: 'Distributed' }).click()
    await expect(page.getByText('Jobs go to Kafka and the worker pool.')).toBeVisible()
    await mode.getByRole('button', { name: 'Local' }).click()
    await expect(page.getByText(/Jobs run in the manager’s process/)).toBeVisible()
    // Pressing the chosen one again keeps it.
    await mode.getByRole('button', { name: 'Local' }).click()
    await expect(mode.getByRole('button', { name: 'Local' })).toHaveAttribute('aria-pressed', 'true')
    await check(page)
    await expect(said(page, 'When and how')).toHaveText('Now · local mode · 0.5 records / min')
    await expect(step(page)).toContainText('Records already sent by order_id are dropped.')
    await page.getByLabel(/^Reason/).fill('  Replay INC-1 ')
    await press(page, 'Start orders_sync')
    await expect(toast(page)).toContainText('orders_sync started.')
    expect(runs(api)[0].query).toEqual({ region: 'eu', limit: '100', reason: 'returned', mode: 'local', rate_limit: '0', record_rate_limit: '0.5', run_reason: 'Replay INC-1' })
  })

  test('the default mode names the deployment’s, and goes back to it', async ({ page, api, server }) => {
    api.db.health = systemHealth()
    plain(api, [])
    await open(page, '/pipelines/plain/run', server)
    await press(page, 'Change: When and how')
    await expect(page.getByText('What this deployment is set to: distributed.')).toBeVisible()
    await press(page, 'Local')
    await press(page, 'Default')
    await check(page)
    await press(page, 'Start plain')
    await expect(toast(page)).toContainText('plain started.')
    expect(runs(api)[0].query).not.toHaveProperty('mode')
  })

  test('refuses a limit that is no plain number, and one out of range', async ({ page, api, server }) => {
    plain(api, [])
    await open(page, '/pipelines/plain/run', server)
    await press(page, 'Change: When and how')
    await expect(page.getByLabel(/^Job rate limit/)).toHaveAttribute('placeholder', 'No limit')
    const limit = page.getByLabel(/^Record rate limit/)
    for (const typed of ['fast', '-1', '0x10', '1,000']) {
      await limit.fill(typed)
      await check(page)
      await expect(limit).toBeFocused()
      await expect(limit).toHaveAccessibleDescription('Enter a number of records per minute, 0 for no limit, or leave it empty.')
    }
    for (const typed of ['0.0001', '9999999999']) {
      await limit.fill(typed)
      await expect(limit).toHaveAccessibleDescription('Enter 0.001 to 1,000,000,000 records per minute, 0 for no limit, or leave it empty.')
    }
    await limit.fill('')
    await page.getByLabel(/^Job rate limit/).fill('x')
    await expect(page.getByLabel(/^Job rate limit/)).toHaveAccessibleDescription(/^Enter a number of jobs per minute/)
    await page.getByLabel(/^Job rate limit/).fill('')
    await check(page)
    await expect(step(page)).toContainText('Ready to start')
  })

  test('claims no limit of a pipeline that works its limits out itself', async ({ page, api, server }) => {
    plain(api, [], { computes_rate_limit: true, computes_record_rate_limit: true })
    await open(page, '/pipelines/plain/run', server)
    await expect(said(page, 'When and how')).toHaveText('Now · default mode · job rate limit decided by the pipeline · record rate limit decided by the pipeline')
    await press(page, 'Change: When and how')
    await expect(page.getByLabel(/^Job rate limit/)).toHaveAttribute('placeholder', 'The pipeline decides')
    await page.getByLabel(/^Record rate limit/).fill('0')
    await check(page)
    await expect(said(page, 'When and how')).toHaveText('Now · default mode · job rate limit decided by the pipeline')
  })

  test('refuses a reason over 500 characters, counted as the API counts them', async ({ page, api, server }) => {
    plain(api, [])
    await open(page, '/pipelines/plain/run', server)
    const reason = page.getByLabel(/^Reason/)
    await reason.fill(`${'é'.repeat(501)}  `)
    await press(page, 'Start plain')
    await expect(reason).toBeFocused()
    await expect(reason).toHaveAccessibleDescription('Keep it to 500 characters; this is 501.')
    expect(runs(api)).toHaveLength(0)
    await reason.fill('🚚'.repeat(500))
    await press(page, 'Start plain')
    await expect(toast(page)).toContainText('plain started.')
    expect(runs(api)[0].query.run_reason).toBe('🚚'.repeat(500))
  })
})

test.describe('Run later', () => {
  test('queues the run in the DLQ with its params, limits and reason, an hour from now', async ({ page, api, server }) => {
    await open(page, '/pipelines/enrich_users/run', server)
    await records(page).fill('[{"id": 1}]')
    await next(page)
    await press(page, 'Later')
    await expect(page.getByText('It waits in the DLQ until then.')).toBeVisible()
    // The DLQ takes no mode.
    await expect(page.getByRole('group', { name: 'Mode' })).toHaveCount(0)
    await page.getByLabel(/^Job rate limit/).fill('0')
    await page.getByLabel(/^Record rate limit/).fill('600')
    await check(page)
    await expect(step(page)).toContainText('Ready to queue')
    await page.getByLabel(/^Reason/).fill('price fix')
    await press(page, 'Show request')
    await expect(curl(page)).toContainText('/dlq/schedule')
    await press(page, 'Queue run')
    await expect(toast(page)).toContainText('enrich_users queued in the DLQ for')
    const [sent] = queued(api)
    expect(sent.body).toMatchObject({ pipeline_name: 'enrich_users', job_payload: { records: [{ id: 1 }], ratio: 0.5 }, rate_limit: 0, record_rate_limit: 600, reason: 'price fix' })
    const { delay_minutes } = sent.body as { delay_minutes: number }
    expect(delay_minutes).toBeGreaterThan(57)
    expect(delay_minutes).toBeLessThanOrEqual(60)
    await page.getByRole('link', { name: 'Open DLQ' }).click()
    await titled(page, 'DLQ')
    await expect(page.getByRole('row', { name: /price fix/ })).toContainText('enrich_users')
  })

  test('says what the manager warns of', async ({ page, api, server }) => {
    api.db.warnings = ["'speed' is not a parameter of plain: it is ignored."]
    plain(api, [])
    await open(page, '/pipelines/plain/run', server)
    await press(page, 'Change: When and how')
    await press(page, 'Later')
    const extra = page.getByLabel(/^Parameters/)
    await extra.fill('[1]')
    await check(page)
    await expect(extra).toBeFocused()
    await expect(extra).toHaveAccessibleDescription('Enter a JSON object, e.g. {"region": "eu"}.')
    await extra.fill('{"speed": 1234567890123456789}')
    await expect(extra).toHaveAccessibleDescription('plain declares no parameters, so nothing checks these.')
    await check(page)
    await press(page, 'Queue run')
    await expect(toast(page)).toContainText("'speed' is not a parameter of plain: it is ignored.")
    expect(queued(api)[0].text).toContain('"job_payload":{"speed":1234567890123456789}')
    // Not asked for, so not sent: the manager refuses what it does not know.
    expect(queued(api)[0].body).not.toHaveProperty('reason')
    expect(queued(api)[0].body).not.toHaveProperty('rate_limit')
  })

  test('a push pipeline with no other parameters can be queued with more', async ({ page, api, server }) => {
    api.db.pipelines[1].parameters.pop()
    await open(page, '/pipelines/enrich_users/run', server)
    await records(page).fill('["a"]')
    await next(page)
    await press(page, 'Later')
    await page.getByLabel(/^Other parameters/).fill('{"region": "eu"}')
    await check(page)
    await press(page, 'Queue run')
    await expect(toast(page)).toContainText('enrich_users queued in the DLQ')
    expect(queued(api)[0].body).toMatchObject({ job_payload: { region: 'eu', records: ['a'] } })
  })

  test('asks for a time that is still to come', async ({ page, api, server }) => {
    plain(api, [])
    await open(page, '/pipelines/plain/run', server)
    await press(page, 'Change: When and how')
    await press(page, 'Later')
    const when = page.getByLabel('Start at')
    await when.fill('2020-01-02T03:04')
    await check(page)
    await expect(when).toBeFocused()
    await expect(when).toHaveAccessibleDescription('This time has passed. Choose a later one.')
    await when.fill('')
    await expect(when).toHaveAccessibleDescription('Choose when it should run.')
    // Two days from now, as the browser's own clock and zone write it.
    await when.fill(await page.evaluate(() => new Date(Date.now() + 2 * 86_400_000 - new Date().getTimezoneOffset() * 60_000).toISOString().slice(0, 16)))
    await check(page)
    await press(page, 'Queue run')
    await expect(toast(page)).toContainText('plain queued in the DLQ')
    const { delay_minutes } = queued(api)[0].body as { delay_minutes: number }
    // A change of clocks in between moves it by an hour.
    expect(Math.abs(delay_minutes - 2 * 24 * 60)).toBeLessThanOrEqual(62)
  })

  test('a queue the manager refuses keeps the form', async ({ page, api, server }) => {
    api.fail('POST', /^\/dlq\/schedule$/, 422, { detail: [{ loc: ['body', 'delay_minutes'], msg: 'too far away' }] })
    plain(api, [])
    await open(page, '/pipelines/plain/run', server)
    await press(page, 'Change: When and how')
    await press(page, 'Later')
    await check(page)
    await press(page, 'Queue run')
    await expect(step(page).getByRole('alert')).toHaveText('delay_minutes: too far away (422)')
    await expect(page.getByRole('button', { name: 'Queue run' })).toBeEnabled()
  })
})

test.describe('The request shown', () => {
  test('is the one that is sent, as curl', async ({ page, api, server }) => {
    await open(page, '/pipelines/orders_sync/run', server)
    await pick(page, field(page, 'region'), 'eu')
    await field(page, 'tags').fill(`["it's"]`)
    await next(page)
    await check(page)
    await press(page, 'Show request')
    // Auth is off here, so there is no header for a token.
    expect(await curl(page).textContent()).toBe(
      `curl -X POST "$REFLOWFY_URL"'/pipelines/sales/orders_sync/run?region=eu&limit=100' \\\n  -H "Content-Type: application/json" \\\n  -d '{\n  "tags": [\n    "it'\\''s"\n  ]\n}'`,
    )
    await press(page, 'Start orders_sync')
    await expect(toast(page)).toContainText('orders_sync started.')
    const [sent] = runs(api)
    expect(`${sent.path}?${new URLSearchParams(sent.query).toString()}`).toBe('/pipelines/sales/orders_sync/run?region=eu&limit=100')
    expect(sent.body).toEqual({ tags: ["it's"] })
  })

  test('puts a long body in a file, shown in short and copied whole', async ({ page, context, api, server }) => {
    await context.grantPermissions(['clipboard-read', 'clipboard-write'])
    api.db.pipelines[0].parameters.push(param('more', 'object'), param('word', 'string'))
    await open(page, '/pipelines/orders_sync/run', server)
    await pick(page, field(page, 'region'), 'eu')
    await field(page, 'tags').fill(JSON.stringify(Array(300).fill('a long tag')))
    await field(page, 'filters').fill(JSON.stringify({ one: ['x'.repeat(100)], note: 'y'.repeat(100), deep: { k: 'z'.repeat(100), l: 1 }, few: 7, single: { k: 'z'.repeat(100) } }))
    await next(page)
    await check(page)
    await press(page, 'Show request')
    await expect(curl(page)).toContainText('-d @body.json')
    await expect(step(page)).toContainText(/body\.json is the [\d,]+-character body/)
    const short = page.getByLabel('body.json in short')
    expect(await short.textContent()).toBe(
      '{\n  "tags": [… 300 items],\n  "filters": {\n    "one": [… 1 item],\n    "note": "… 102 characters",\n    "deep": {… 2 keys},\n    "few": 7,\n    "single": {… 1 key}\n  }\n}',
    )
    await press(page, 'Copy body.json')
    const copied = JSON.parse(await page.evaluate(() => navigator.clipboard.readText())) as { tags: string[] }
    expect(copied.tags).toHaveLength(300)
  })

  test.describe('with a token', () => {
    test.use({ token: 'secret' })
    test('names the token without showing it', async ({ page, api, server }) => {
      plain(api, [])
      await page.addInitScript(() => sessionStorage.setItem('reflowfy.token', 'secret'))
      await open(page, '/pipelines/plain/run', server)
      await press(page, 'Show request')
      expect(await curl(page).textContent()).toBe(`curl -X POST "$REFLOWFY_URL"'/pipelines/plain/run' \\\n  -H "Authorization: Bearer $REFLOWFY_API_TOKEN"`)
      await press(page, 'Start plain')
      await expect(toast(page)).toContainText('plain started.')
      expect(runs(api)[0].auth).toBe('Bearer secret')
    })

    test('a token that is refused leads to the sign-in, and back to the form', async ({ page, api, server }) => {
      plain(api, [])
      await page.addInitScript(() => sessionStorage.setItem('reflowfy.token', sessionStorage.getItem('reflowfy.token') ?? 'secret'))
      await open(page, '/pipelines/plain/run', server)
      await expect(page.getByRole('button', { name: 'Start plain' })).toBeVisible()
      api.token = 'rotated'
      await press(page, 'Start plain')
      await expect(page).toHaveURL(/#\/sign-in\?to=%2Fpipelines%2Fplain%2Frun/)
      expect(api.db.executions.some((e) => e.pipeline_name === 'plain')).toBe(false)
    })
  })
})

test.describe('A run that is refused', () => {
  const refusals: [number, unknown, string][] = [
    [400, { detail: { error: 'Pipeline refused the run', execution_id: null } }, 'Pipeline refused the run (400)'],
    [404, { detail: "Pipeline 'plain' not found" }, "Pipeline 'plain' not found (404)"],
    [422, { detail: { error: 'region: field required', declared_parameters: ['region'] } }, 'region: field required (422)'],
    [502, { error: 'The manager is unavailable' }, 'The manager is unavailable (502)'],
  ]
  for (const [status, body, says] of refusals)
    test(`says why (${status}), and can be tried again`, async ({ page, api, server }) => {
      const answers = api.fail('POST', /\/run$/, status, body)
      plain(api, [])
      await open(page, '/pipelines/plain/run', server)
      await press(page, 'Start plain')
      const refused = step(page).getByRole('alert')
      await expect(refused).toHaveText(says)
      await expect(page.getByRole('dialog', { name: 'Run plain' })).toBeVisible()
      // It was about the form as it was sent.
      await page.getByLabel(/^Reason/).fill('again')
      await expect(refused).toHaveCount(0)
      answers()
      await press(page, 'Start plain')
      await expect(toast(page)).toContainText('plain started.')
      expect(runs(api)).toHaveLength(2)
    })

  test('does not say that nothing happened when no answer came', async ({ page, api, server }) => {
    plain(api, [])
    await open(page, '/pipelines/plain/run', server)
    await expect(page.getByRole('button', { name: 'Start plain' })).toBeVisible()
    server.hold('POST', /\/run$/)
    await press(page, 'Start plain')
    await expect(page.getByRole('button', { name: 'Sending…' })).toBeDisabled()
    await expect(page.getByRole('button', { name: 'Change: When and how' })).toBeDisabled()
    await server.down()
    await expect(step(page).getByRole('alert')).toHaveText('The API did not answer, so it is not known whether this was done. Look before you try again.')
  })

  test('is told on the page once its form was closed', async ({ page, api, server }) => {
    api.fail('POST', /\/run$/, 422, { detail: { error: 'not today' } })
    plain(api, [])
    await open(page, '/pipelines/plain/run', server)
    const answer = server.hold('POST', /\/run$/)
    await press(page, 'Start plain')
    await page.getByRole('dialog').getByRole('button', { name: 'Close' }).click()
    await expect(page.getByRole('dialog')).toBeHidden()
    await expect(page).toHaveURL(/#\/pipelines$/)
    answer()
    await expect(toast(page)).toContainText('plain was not started: not today (422)')
  })

  test('a queued one too', async ({ page, api, server }) => {
    api.fail('POST', /^\/dlq\/schedule$/, 502, {})
    plain(api, [])
    await open(page, '/pipelines/plain/run', server)
    await press(page, 'Change: When and how')
    await press(page, 'Later')
    await check(page)
    const answer = server.hold('POST', /^\/dlq\/schedule$/)
    await press(page, 'Queue run')
    await page.getByRole('dialog').getByRole('button', { name: 'Close' }).click()
    await expect(page.getByRole('dialog')).toBeHidden()
    await expect(page).toHaveURL(/#\/pipelines$/)
    answer()
    await expect(toast(page)).toContainText('plain was not queued: The manager is unavailable (502)')
  })
})

test.describe('The panel', () => {
  test('starts the run on the page it was opened over, with a link to it', async ({ page, api, server }) => {
    plain(api, [])
    await openPipelines(page, server)
    await page.getByRole('link', { name: 'Create run of plain' }).click()
    await press(page, 'Start plain')
    await expect(toast(page)).toContainText('plain started.')
    await expect(page.getByRole('dialog', { name: 'Run plain' })).toBeHidden()
    await expect(page).toHaveURL(/#\/pipelines$/)
    await expect(page.getByRole('row', { name: /^plain/ })).toContainText('Pending')
    await page.getByRole('link', { name: 'Open the run' }).click()
    await expect(page).toHaveURL(/#\/pipelines\?run=e-new-0003$/)
  })

  test('asks before it throws away what was typed', async ({ page, api, server }) => {
    plain(api, [param('word', 'string')])
    await open(page, '/pipelines/plain/run', server)
    await field(page, 'word').fill('typed')
    const close = page.getByRole('dialog', { name: 'Run plain' }).getByRole('button', { name: 'Close' })
    await close.click()
    await press(page, 'Keep editing')
    await expect(field(page, 'word')).toHaveValue('typed')
    // Typed and taken back is nothing typed.
    await field(page, 'word').fill('')
    await close.click()
    await expect(page.getByRole('dialog')).toBeHidden()
    await expect(page).toHaveURL(/#\/pipelines$/)
  })

  test('says why a pipeline without a run route has no form', async ({ page, api, server }) => {
    plain(api, [param('mode', 'string')], { run_path: null })
    await open(page, '/pipelines/plain/run', server)
    await expect(page.getByRole('dialog')).toContainText('The API cannot run plain: one of its parameters has a name that the run route uses itself.')
    await expect(page.getByRole('button', { name: /^Start/ })).toHaveCount(0)
  })

  test('an unknown pipeline is not found', async ({ page, server }) => {
    await open(page, '/pipelines/nope/run', server)
    await expect(page.getByRole('dialog')).toContainText('No pipeline named nope')
  })
})

test.describe('Filled in from an earlier run', () => {
  test('its params are in the fields, but no credential, and those not declared are named', async ({ page, api, server }) => {
    plain(api, [
      param('word', 'string'),
      param('tags', 'array'),
      param('filters', 'object'),
      param('count', 'integer', { default: 5 }),
      param('dry_run', 'boolean', { default: false, description: 'Send nothing' }),
      param('strict', 'boolean'),
      param('url', 'string', { required: true }),
      param('auth', 'object'),
      param('hook', 'string'),
      param('use_token', 'boolean', { default: true, description: 'With the token' }),
      param('use_secret', 'boolean'),
    ])
    ranWith(api, {
      word: 'a b',
      tags: ['a', 'b'],
      filters: { vip: true },
      // The parameter has another type since.
      count: { nested: true },
      dry_run: 'yes',
      strict: 'off',
      url: 'postgresql://app:***@db/orders',
      auth: { user: 'me', password: '***' },
      hook: 'https://hooks.test/x?token=***&y=1',
      use_token: '***',
      use_secret: '***',
      old_name: 1,
      _dlq_source: true,
    })
    await open(page, '/pipelines/plain/run?from=e-run-0001', server)
    await expect(page.getByText(/Filled in from execution/)).toContainText('e-run-00')
    await expect(field(page, 'word')).toHaveValue('a b')
    await expect(field(page, 'tags')).toHaveValue('["a","b"]')
    await expect(field(page, 'filters')).toHaveValue('{"vip":true}')
    await expect(field(page, 'count')).toHaveValue('5')
    await expect(page.getByRole('checkbox', { name: 'Send nothing' })).toBeChecked()
    await expect(chosen(page, 'strict')).toHaveText('false')
    for (const name of ['url', 'auth', 'hook']) {
      await expect(field(page, name)).toHaveValue('')
      await expect(field(page, name)).toHaveAccessibleDescription(/^It holds a credential, which is masked here, so it was not copied\. Enter it again\./)
    }
    await expect(page.getByRole('checkbox', { name: 'With the token' })).toBeChecked()
    await expect(chosen(page, 'use_secret')).toHaveText('Not set')
    await field(page, 'url').fill('postgresql://app:new@db/orders')
    await next(page)
    await expect(page.getByText('Not copied, because plain does not declare it: old_name.')).toBeVisible()
    await check(page)
    await press(page, 'Start plain')
    await expect(toast(page)).toContainText('plain started.')
    expect(runs(api)[0].query).toEqual({ word: 'a b', count: '5', dry_run: 'true', strict: 'false', url: 'postgresql://app:new@db/orders', use_token: 'true' })
  })

  test('a choice that is not offered any more has to be chosen again', async ({ page, api, server }) => {
    plain(api, [param('level', 'integer', { choices: [1, 2], default: 1 }), param('size', 'string', { choices: ['s', 'm'] }), param('shape', 'string', { choices: ['', 'round'], default: 'round' })])
    // The API may have kept a choice as text.
    ranWith(api, { level: '2', size: 'xl', shape: '' })
    await open(page, '/pipelines/plain/run?from=e-run-0001', server)
    await expect(page.getByText(/Filled in from execution/)).toBeVisible()
    await expect(chosen(page, 'level')).toHaveText('2')
    await expect(chosen(page, 'shape')).toHaveText('""')
    await next(page)
    await expect(field(page, 'size')).toHaveAccessibleDescription('Pick one of s, m.')
    await pick(page, field(page, 'size'), 'm')
    await next(page)
    await expect(said(page, 'Parameters')).toHaveText('level=2 · size=m · shape=""')
  })

  test('empty text is given again until it is given up', async ({ page, api, server }) => {
    plain(api, [param('word', 'string', { default: 'ok' }), param('note', 'string'), param('gap', 'string')])
    ranWith(api, { word: '', note: '', gap: ' ' })
    await open(page, '/pipelines/plain/run?from=e-run-0001', server)
    await expect(field(page, 'word')).toHaveAttribute('placeholder', 'Empty text')
    await expect(field(page, 'gap')).toHaveAttribute('placeholder', 'Blank text')
    await expect(field(page, 'word')).toHaveAccessibleDescription(/^Given as empty text, as in that run\./)
    await press(page, 'Leave out: note')
    await expect(page.getByRole('button', { name: 'Leave out: note' })).toHaveCount(0)
    await next(page)
    await expect(said(page, 'Parameters')).toHaveText('word="" · gap=" "')
    await press(page, 'Change: Parameters')
    await press(page, 'Use the default: word')
    await expect(field(page, 'word')).toHaveAttribute('placeholder', 'Default: ok')
    await next(page)
    await check(page)
    await press(page, 'Start plain')
    await expect(toast(page)).toContainText('plain started.')
    expect(runs(api)[0].query).toEqual({ gap: ' ' })
  })

  test('null is given again only when the run is queued', async ({ page, api, server }) => {
    plain(api, [
      param('top', 'integer', { default: 5 }),
      param('loud', 'boolean', { default: true, description: 'Say more' }),
      param('level', 'string', { default: 'low', choices: ['low', 'high'] }),
      param('strict', 'boolean'),
      param('who', 'string', { required: true }),
    ])
    ranWith(api, { top: null, loud: null, level: null, strict: null, who: null })
    await open(page, '/pipelines/plain/run?from=e-run-0001', server)
    await expect(field(page, 'top')).toHaveValue('5')
    await expect(field(page, 'top')).toHaveAccessibleDescription(/^That run was given null\. Only a queued run can be, so this is the default\./)
    await expect(page.getByText('That run was given null.').locator('visible=true')).toHaveCount(3)
    await field(page, 'who').fill('me')
    await next(page)
    await press(page, 'Later')
    await press(page, 'Change: Parameters')
    await expect(field(page, 'top')).toHaveAttribute('placeholder', 'null')
    await expect(chosen(page, 'loud')).toHaveText('null')
    await expect(chosen(page, 'level')).toHaveText('null')
    await press(page, 'Use the default: loud')
    await press(page, 'Use the default: level')
    await expect(page.getByRole('checkbox', { name: 'Say more' })).toBeChecked()
    await next(page)
    await check(page)
    await press(page, 'Queue run')
    await expect(toast(page)).toContainText('plain queued in the DLQ')
    expect((queued(api)[0].body as { job_payload: object }).job_payload).toEqual({ top: null, loud: true, level: 'low', strict: null, who: 'me' })
  })

  test('a push run kept only the number of its records', async ({ page, api, server }) => {
    api.db.stats.set('e-old-0003', stats(api.db.executions[2], { runtime_params: { records: { count: 1200 }, ratio: 0.75 } }))
    await open(page, '/pipelines/enrich_users/run?from=e-old-0003', server)
    await expect(records(page)).toHaveAccessibleDescription(/^That run pushed 1,200 records\. Only their number is kept, so paste the records again\./)
    await expect(records(page)).toHaveValue('')
    await expect(field(page, 'ratio')).toHaveValue('0.75')
  })

  test('the records of a run from before that are copied, unless they hold a credential', async ({ page, api, server }) => {
    api.db.executions[1].pipeline_name = 'enrich_users'
    api.db.stats.set('e-old-0003', stats(api.db.executions[2], { runtime_params: { records: [{ id: 1 }] } }))
    api.db.stats.set('e-done-0002', stats(api.db.executions[1], { runtime_params: { records: [{ id: 1, password: '***' }] } }))
    await open(page, '/pipelines/enrich_users/run?from=e-old-0003', server)
    await expect(records(page)).toHaveValue('[\n  {\n    "id": 1\n  }\n]')
    await open(page, '/pipelines/enrich_users/run?from=e-done-0002', server)
    await expect(records(page)).toHaveAccessibleDescription(/^These records held credentials, which are masked here\. Paste them again\./)
    await expect(records(page)).toHaveValue('')
  })

  test('keeps what was typed when the run is read late, and waits for it before the start', async ({ page, api, server }) => {
    plain(api, [param('count', 'integer', { default: 100 }), param('word', 'string')])
    ranWith(api, { count: 7, word: 'late' })
    const answers = api.fail('GET', /\/stats$/, 503)
    await open(page, '/pipelines/plain/run?from=e-run-0001', server)
    await expect(page.getByText(/Execution e-run-00 could not be read, so its parameters are not filled in yet/)).toBeVisible()
    await field(page, 'count').fill('42')
    await next(page)
    await check(page)
    await expect(page.getByRole('button', { name: 'That run could not be read' })).toBeDisabled()
    answers()
    await press(page, 'Start plain')
    await expect(toast(page)).toContainText('plain started.')
    expect(runs(api)[0].query).toEqual({ count: '42', word: 'late' })
  })

  test('says while it is read, and when that run is gone', async ({ page, api, server }) => {
    plain(api, [])
    const answer = server.hold('GET', /\/stats$/)
    await open(page, '/pipelines/plain/run?from=e-gone-001', server)
    await expect(page.getByText('Reading the parameters of execution e-gone-0…')).toBeVisible()
    await expect(page.getByRole('button', { name: 'Reading that run’s parameters…' })).toBeDisabled()
    answer()
    await expect(page.getByText('Execution e-gone-0 is not there any more, so nothing is filled in from it.')).toBeVisible()
    await expect(page.getByText(/Filled in from/)).toHaveCount(0)
    await expect(page.getByRole('button', { name: 'Start plain' })).toBeEnabled()
  })

  test('the params of a pipeline that declares none are given again when it is queued', async ({ page, api, server }) => {
    plain(api, [])
    ranWith(api, { region: 'eu', token: '***', secret: '***' })
    await open(page, '/pipelines/plain/run?from=e-run-0001', server)
    await press(page, 'Change: When and how')
    await expect(page.getByText('Not copied, because plain does not declare them: region, token, secret.')).toBeVisible()
    await press(page, 'Later')
    await expect(page.getByLabel(/^Parameters/)).toHaveValue('{\n  "region": "eu"\n}')
    await expect(page.getByText('Not copied, because the console is not shown them: token, secret.')).toBeVisible()
    await check(page)
    await press(page, 'Queue run')
    await expect(toast(page)).toContainText('plain queued in the DLQ')
    expect(queued(api)[0].body).toMatchObject({ job_payload: { region: 'eu' } })
  })

  test('numbers are given again as they were written: 10.0 is not 10', async ({ page, api, server }) => {
    plain(api, [param('rates', 'object'), param('steps', 'array', { default: [new TypedNumber('1.0')] }), param('share', 'number'), param('size', 'number', { default: new TypedNumber('2.0'), choices: [1.5, new TypedNumber('2.0')] })])
    ranWith(api, { rates: { eu: new TypedNumber('2.0') }, share: new TypedNumber('3.0') })
    await open(page, '/pipelines/plain/run?from=e-run-0001', server)
    await expect(field(page, 'rates')).toHaveValue('{"eu":2.0}')
    await expect(field(page, 'steps')).toHaveValue('[1.0]')
    await next(page)
    await check(page)
    await press(page, 'Start plain')
    await expect(toast(page)).toContainText('plain started.')
    expect(runs(api)[0].text).toBe('{"rates":{"eu":2.0},"steps":[1.0]}')
    expect(runs(api)[0].query).toEqual({ share: '3.0', size: '2.0' })

    const stored = '{"records":[{"price":10.0,"id":1}],"ratio":2.0}'
    api.db.archive = [archivedRow({ pipeline_name: 'enrich_users', job_payload: parseTyped(stored) as Record<string, unknown> })]
    await open(page, '/dlq?tab=archive', server)
    await press(page, 'Queue again…')
    await expect(records(page)).toHaveValue('[\n  {\n    "price": 10.0,\n    "id": 1\n  }\n]')
    await press(page, 'Queue run')
    await expect(toast(page)).toContainText('enrich_users queued for')
    expect(queued(api)[0].text).toContain('"records":[{"price":10.0,"id":1}]')
    expect(queued(api)[0].text).toContain('"ratio":2.0')
  })

  test('a run queued before fills in its params, limits and reason', async ({ page, api, server }) => {
    api.db.archive = [archivedRow({ pipeline_name: 'enrich_users', job_payload: { records: ['a', 'b'], ratio: 2 }, rate_limit: 0, record_rate_limit: 600, reason: 'first try', error_message: 'gone' })]
    await open(page, '/dlq?tab=archive', server)
    await press(page, 'Queue again…')
    await expect(records(page)).toHaveValue('[\n  "a",\n  "b"\n]')
    await expect(page.getByLabel(/^Job rate limit/)).toHaveValue('0')
    await expect(page.getByLabel(/^Record rate limit/)).toHaveValue('600')
    await expect(page.getByLabel(/^Reason/)).toHaveValue('first try')
    await page.getByLabel(/^Reason/).fill('')
    await press(page, 'Queue run')
    await expect(toast(page)).toContainText('enrich_users queued for')
    expect(queued(api)[0].body).toMatchObject({ job_payload: { records: ['a', 'b'], ratio: 2 }, rate_limit: 0, record_rate_limit: 600 })
    expect(queued(api)[0].body).not.toHaveProperty('reason')
  })
})

test.describe('A list that is searched', () => {
  test('is typed into, says when nothing matches, and chooses by keyboard', async ({ page, api, server }) => {
    api.db.executions.push(execution({ execution_id: 'e-enrich-9', pipeline_name: 'enrich_users', state: 'completed', created_at: ago(2), completed_at: ago(1) }))
    await open(page, '/dlq', server)
    await press(page, 'Queue a run')
    const list = page.getByLabel('Pipeline', { exact: true })
    await expect(list).toHaveText('Choose a pipeline…')
    await list.click()
    const search = page.getByRole('combobox', { name: 'Search: the list' })
    await search.fill('zzz')
    await expect(page.getByText('Nothing matches.')).toBeVisible()
    await search.fill('enrich')
    await expect(page.getByRole('option')).toHaveText(['pipelines/enrich_users'])
    await search.press('Enter')
    await expect(page.getByRole('listbox')).toBeHidden()
    await expect(list).toHaveText('pipelines/enrich_users')
    await expect(records(page)).toBeVisible()
    // The one chosen is ticked.
    await list.click()
    await expect(page.getByRole('option', { name: 'pipelines/enrich_users' })).toHaveAttribute('aria-selected', 'true')
    // The list is drawn before it has the focus; until then Escape is the panel's.
    await expect(search).toBeFocused()
    await page.keyboard.press('Escape')
    await expect(page.getByRole('listbox')).toBeHidden()
    await expect(page.getByRole('dialog')).toBeVisible()
  })

  test('shows a value that is not in it as it is', async ({ page, server }) => {
    await open(page, '/errors?pipeline=gone_since', server)
    const list = page.getByRole('combobox', { name: 'Pipeline' })
    await expect(list).toHaveText('gone_since')
    await list.click()
    await page.getByRole('combobox', { name: 'Search: Pipeline' }).fill('all')
    await page.getByRole('option', { name: 'All pipelines' }).click()
    await expect(page).toHaveURL(/#\/errors$/)
  })
})
