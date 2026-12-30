import { act, cleanup, fireEvent, screen, waitFor, within } from '@testing-library/react'
import type { UserEvent } from '@testing-library/user-event'
import { describe, expect, it } from 'vitest'
import { EXECUTIONS } from '../../src/api/mockData'
import { fakeApi, listedPipeline, noApi, stats, systemHealth } from './fakeApi'
import { onSource, pick, renderAt, titled, toastSays } from './render'

const start = (name: string) => screen.getByRole('button', { name: `Start ${name}` })
const curl = () => screen.getByLabelText('The same request with curl')
const press = (user: UserEvent, name: string | RegExp) => user.click(screen.getByRole('button', { name }))
/** From the parameters to when and how the run goes. */
const toOptions = (user: UserEvent) => press(user, 'Next: when and how')
/** To the last step, with the request shown. */
async function toRequest(user: UserEvent) {
  if (screen.queryByRole('button', { name: 'Next: when and how' })) await toOptions(user)
  await press(user, 'Next: check and start')
  await press(user, 'Show request')
}
/** Through every step, and starts the run. */
async function startRun(user: UserEvent, name: string) {
  await toOptions(user)
  await press(user, 'Next: check and start')
  await user.click(start(name))
}
const change = (user: UserEvent, step: string) => press(user, `Change: ${step}`)
/** The step that is open, and what a step that is done says it holds. */
const step = () => document.querySelector<HTMLElement>('.arch-steps [aria-current="step"]')!
const said = (name: string) => screen.getByRole('heading', { name }).closest('li')!.querySelector('.arch-said')!

describe('What the run is sent', () => {
  const options = { required: false, description: '' }

  it('is the digits typed, not the nearest number JavaScript has', async () => {
    const api = fakeApi()
    api.db.pipelines = [
      { ...listedPipeline({ name: 'big', kind: 'push', records_per_job: 10 }), parameters: [
        { name: 'records', type: 'array', required: true, description: '' },
        { name: 'after', type: 'integer', ...options },
        { name: 'ids', type: 'array', ...options },
      ] },
    ]
    const { user } = await renderAt('/pipelines/big/run')
    await onSource('live')
    const records = '[{"order_id":1234567890123456789,"note":"9007199254740993"},{"order_id":-9007199254740993}]'
    fireEvent.change(await screen.findByLabelText(/^records/), { target: { value: records } })
    await user.type(screen.getByLabelText(/^after/), '9007199254740993')
    await user.type(screen.getByLabelText(/^ids/), '9007199254740995, 7')
    await toRequest(user)
    expect(curl()).toHaveTextContent('1234567890123456789')
    await user.click(start('big'))
    await waitFor(() => expect(api.sent('POST', /\/run$/)).toHaveLength(1))
    const [sent] = api.sent('POST', /\/run$/)
    expect(sent.query.after).toBe('9007199254740993')
    expect(sent.text).toBe(`{"ids":[9007199254740995,7],"records":${records}}`)
  })

  it('leaves an optional bool out until it is chosen', async () => {
    const api = fakeApi()
    api.db.pipelines = [listedPipeline({ name: 'flags', parameters: [
      { name: 'dry', type: 'boolean', ...options },
      { name: 'loud', type: 'boolean', ...options, default: true },
    ] })]
    const { user } = await renderAt('/pipelines/flags/run')
    await onSource('live')
    await screen.findByLabelText(/^dry/)
    await toOptions(user)
    expect(said('Parameters')).toHaveTextContent(/^loud=true$/)
    await change(user, 'Parameters')
    await pick(user, screen.getByLabelText(/^dry/), 'false')
    await toOptions(user)
    expect(said('Parameters')).toHaveTextContent('dry=false')
    await change(user, 'Parameters')
    await pick(user, screen.getByLabelText(/^dry/), 'true')
    await toRequest(user)
    await user.click(start('flags'))
    await waitFor(() => expect(api.sent('POST', /\/run$/)[0]?.query).toMatchObject({ dry: 'true', loud: 'true' }))
  })
})

describe('Running a pull pipeline on the mock', () => {
  it('refuses missing and bad fields, at the step they are in, then starts the run on the same page', async () => {
    noApi()
    const { user, router } = await renderAt('/pipelines/customer_sync/run')
    await onSource('mock')
    await titled('Run customer_sync')
    expect(step()).toHaveTextContent('Parameters')

    await toOptions(user)
    expect(step()).toHaveTextContent('Parameters')
    expect(screen.getByText('tenant is required.')).toBeInTheDocument()
    expect(screen.getByLabelText(/tenant/)).toHaveFocus()
    await pick(user, screen.getByLabelText(/tenant/), 'apac')
    await user.click(document.getElementById('p-dry_run')!)
    await toOptions(user)

    await user.type(screen.getByLabelText(/Job rate limit/), '-3')
    // Its own step is not held up by a later one, but the last step is.
    await change(user, 'Parameters')
    await toOptions(user)
    await press(user, 'Next: check and start')
    expect(step()).toHaveTextContent('When and how')
    expect(screen.getByText('Enter a number of jobs per minute, 0 for no limit, or leave it empty.')).toBeInTheDocument()
    expect(screen.getByLabelText(/Job rate limit/)).toHaveFocus()
    await user.clear(screen.getByLabelText(/Job rate limit/))
    await user.type(screen.getByLabelText(/Job rate limit/), '30')
    await press(user, 'Local')
    expect(screen.getByText(/Jobs run in the manager/)).toBeInTheDocument()
    await toRequest(user)
    expect(said('When and how')).toHaveTextContent('Now · local mode · 30 jobs / min')
    expect(curl()).toHaveTextContent('tenant=apac')
    expect(curl()).toHaveTextContent('dry_run=true')
    expect(step()).toHaveTextContent('Records already sent by customer_id are dropped')
    await change(user, 'When and how')
    await press(user, 'Distributed')
    await press(user, 'Next: check and start')

    await user.click(start('customer_sync'))
    await toastSays('customer_sync started.')
    await waitFor(() => expect(router.state.location.pathname).toBe('/pipelines'))
    await waitFor(() => expect(screen.queryByRole('dialog', { name: 'Run customer_sync' })).not.toBeInTheDocument())
    await user.click(screen.getByRole('link', { name: 'Open the run' }))
    expect(router.state.location.pathname).toBe('/pipelines')
    expect(router.state.location.search).toMatch(/^\?run=[0-9a-f-]+$/)
  })

  it('checks whole numbers and defaults, and shows the pipeline limit', async () => {
    noApi()
    const { user } = await renderAt('/pipelines/audit_log_archive/run')
    await onSource('mock')
    const days = screen.getByLabelText(/older_than_days/)
    expect(days).toHaveValue('30')
    await user.clear(days)
    await toRequest(user)
    expect(said('When and how')).toHaveTextContent('240 jobs / min')
    expect(curl()).not.toHaveTextContent('older_than_days')
    await change(user, 'Parameters')
    await user.type(screen.getByLabelText(/older_than_days/), '1.5')
    await toOptions(user)
    expect(screen.getByText('Enter a whole number, e.g. 5000.')).toBeInTheDocument()
    expect(screen.getByLabelText(/older_than_days/)).toHaveAttribute('aria-invalid', 'true')
  })

  it('opens a pipeline without parameters at the last step', async () => {
    noApi()
    const { user } = await renderAt('/pipelines/fx_rates_ingest/run')
    await onSource('mock')
    expect(step()).toHaveTextContent('Ready to start')
    expect(step()).toHaveTextContent('This pipeline takes no parameters.')
    expect(said('When and how')).toHaveTextContent('Now · default mode · no rate limit')
    await user.click(start('fx_rates_ingest'))
    await toastSays('fx_rates_ingest started.')
  })

  it('goes back to the panel it was opened from', async () => {
    noApi()
    const { user, router } = await renderAt('/pipelines/customer_sync?tab=runs')
    await onSource('mock')
    await user.click(within(screen.getByRole('dialog', { name: 'customer_sync' })).getByRole('link', { name: 'Create run' }))
    expect(router.state.location.pathname).toBe('/pipelines/customer_sync/run')
    await user.click(within(await screen.findByRole('dialog', { name: 'Run customer_sync' })).getByRole('button', { name: 'Close' }))
    expect(router.state.location.pathname + router.state.location.search).toBe('/pipelines/customer_sync?tab=runs')
  })

  it('prefills from an earlier execution with ?from=', async () => {
    noApi()
    const from = EXECUTIONS[21]
    await renderAt(`/pipelines/returns_backfill/run?from=${from.execution_id}`)
    await onSource('mock')
    expect(screen.getByText(/Filled in from execution/)).toHaveTextContent(from.execution_id.slice(0, 8))
    for (const [k, v] of Object.entries(from.runtime_params)) {
      if (typeof v !== 'object' && screen.queryByLabelText(new RegExp(`^${k}`))) {
        expect(screen.getByLabelText(new RegExp(`^${k}`))).toHaveValue(String(v))
      }
    }
  })

  it('queues a run for later in the DLQ', async () => {
    noApi()
    const { user, router } = await renderAt('/pipelines/catalog_snapshot/run')
    await onSource('mock')
    await toOptions(user)
    await press(user, 'Later')
    // The DLQ takes both limits, but no mode.
    expect(screen.getByLabelText(/Job rate limit/)).toBeInTheDocument()
    expect(screen.getByLabelText(/Record rate limit/)).toBeInTheDocument()
    expect(screen.queryByRole('group', { name: 'Mode' })).not.toBeInTheDocument()
    fireEvent.change(screen.getByLabelText('Start at'), { target: { value: '2020-01-02T03:04' } })
    await press(user, 'Next: check and start')
    expect(screen.getByText('This time has passed. Choose a later one.')).toBeInTheDocument()
    fireEvent.change(screen.getByLabelText('Start at'), { target: { value: '2030-01-02T03:04' } })
    await toRequest(user)
    expect(curl()).toHaveTextContent('/dlq/schedule')
    expect(curl()).toHaveTextContent('"pipeline_name": "catalog_snapshot"')
    await user.type(screen.getByLabelText(/^Reason/), 'after the freeze')
    await press(user, 'Queue run')
    await toastSays(/catalog_snapshot queued in the DLQ for/)
    await user.click(screen.getByRole('link', { name: 'Open DLQ' }))
    expect(router.state.location.pathname).toBe('/dlq')
  })

  it('asks for a time when the one to run at cannot be read', async () => {
    noApi()
    const { user } = await renderAt('/pipelines/catalog_snapshot/run')
    await onSource('mock')
    await toOptions(user)
    await press(user, 'Later')
    fireEvent.change(screen.getByLabelText('Start at'), { target: { value: '' } })
    await press(user, 'Next: check and start')
    expect(screen.getByText('Choose when it should run.')).toBeInTheDocument()
    expect(screen.getByLabelText('Start at')).toHaveFocus()
  })

  it('says an unknown pipeline is not found', async () => {
    noApi()
    await renderAt('/pipelines/nope/run')
    await onSource('mock')
    expect(screen.getByText('No pipeline named nope')).toBeInTheDocument()
  })
})

describe('Running a push pipeline on the mock', () => {
  it('checks the records and estimates the jobs', async () => {
    noApi()
    const { user } = await renderAt('/pipelines/order_enrichment/run')
    await onSource('mock')
    const records = screen.getByLabelText(/^records/)
    await toOptions(user)
    expect(screen.getByText('Paste the records to push: a JSON list of objects or strings.')).toBeInTheDocument()

    const tries: [string, string | RegExp][] = [
      ['nope', /^Not valid JSON: /],
      ['{{}', 'records must be a JSON list, e.g. [{"order_id": "…"}] or ["…", "…"].'],
      ['[[]', 'records is empty: the API rejects an empty list.'],
    ]
    for (const [text, err] of tries) {
      await user.clear(records)
      await user.type(records, text)
      expect(within(records.closest<HTMLElement>('[role="group"]')!).getByText(err)).toBeInTheDocument()
    }

    await user.click(screen.getByRole('button', { name: 'Insert example objects' }))
    await pick(user, screen.getByLabelText(/currency/), 'GBP')
    await toRequest(user)
    expect(said('Records and parameters')).toHaveTextContent('3 records · currency=GBP')
    expect(step()).toHaveTextContent('3 records in 1 job.')
    expect(curl()).toHaveTextContent('"order_id": "ORD-2026-48213"')
    await user.click(start('order_enrichment'))
    await toastSays('order_enrichment started.')
  })
})

describe('Running a pipeline on the API', () => {
  it('posts to its run path and links to the new execution', async () => {
    const api = fakeApi()
    const { user, router } = await renderAt('/pipelines/orders_sync/run?from=e-run-0001')
    await onSource('live')
    await titled('Run orders_sync')
    await waitFor(() => expect(screen.getByLabelText(/region/)).toHaveTextContent(/^eu\b/))
    await startRun(user, 'orders_sync')
    await toastSays('orders_sync started.')
    // Once the form has closed, the link opens the run over the page it was on.
    await waitFor(() => expect(router.state.location.pathname).toBe('/pipelines'))
    await waitFor(() => expect(screen.getByRole('link', { name: 'Open the run' })).toHaveAttribute('href', '/pipelines?run=e-new-0003'))
    const [call] = api.sent('POST', /\/pipelines\/sales\/orders_sync\/run$/)
    expect(call.query).toMatchObject({ region: 'eu', limit: '100' })
    // Not chosen: the manager's own EXECUTION_MODE decides.
    expect(call.query).not.toHaveProperty('mode')
  })

  it('sends both limits and the reason, and shows them in the request', async () => {
    const api = fakeApi()
    ;(api.db.pipelines[0].parameters as unknown[]).push({ name: 'reason', type: 'string', required: false, description: 'The pipeline’s own parameter' })
    api.db.pipelines[0].record_rate_limit = 5000
    const { user } = await renderAt('/pipelines/orders_sync/run')
    await onSource('live')
    await pick(user, await screen.findByLabelText(/region/), 'eu')
    await user.type(document.getElementById('p-reason')!, 'returned')
    await toOptions(user)
    expect(screen.getByLabelText(/Record rate limit/)).toHaveAttribute('placeholder', 'Pipeline default: 5,000')
    await user.type(screen.getByLabelText(/Job rate limit/), '30')
    await user.type(screen.getByLabelText(/Record rate limit/), '0')
    await toRequest(user)
    await user.type(document.getElementById('reason')!, 'Replay INC-1')
    expect(said('When and how')).toHaveTextContent(/30 jobs \/ min$/)
    expect(curl()).toHaveTextContent('record_rate_limit=0')
    expect(curl()).toHaveTextContent('run_reason=Replay')
    await user.click(start('orders_sync'))
    await toastSays(/started/)
    expect(api.sent('POST', /\/run$/)[0].query).toMatchObject({ rate_limit: '30', record_rate_limit: '0', run_reason: 'Replay INC-1', reason: 'returned' })
  })

  it('claims no limit of a pipeline that works its limits out itself', async () => {
    const api = fakeApi()
    Object.assign(api.db.pipelines[0], { rate_limit: null, computes_rate_limit: true, computes_record_rate_limit: true })
    const { user } = await renderAt('/pipelines/orders_sync/run')
    await onSource('live')
    await pick(user, await screen.findByLabelText(/region/), 'eu')
    await toOptions(user)
    expect(screen.getByLabelText(/Job rate limit/)).toHaveAttribute('placeholder', 'The pipeline decides')
    expect(screen.getByLabelText(/Record rate limit/)).toHaveAttribute('placeholder', 'The pipeline decides')
    await user.type(screen.getByLabelText(/Record rate limit/), '0')
    await toRequest(user)
    expect(said('When and how')).toHaveTextContent('Now · default mode · job rate limit decided by the pipeline')
    expect(said('When and how')).not.toHaveTextContent(/no rate limit|record rate limit/)
  })

  it('says why a pipeline without a run route has no form', async () => {
    const api = fakeApi()
    api.db.pipelines[0].run_path = null
    await renderAt('/pipelines/orders_sync/run')
    await onSource('live')
    expect(await screen.findByText(/^The API cannot run orders_sync: one of its parameters/)).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: /Start/ })).toBeNull()
  })

  it('refuses a reason over 500 characters and a record limit that is no number', async () => {
    const api = fakeApi()
    const { user } = await renderAt('/pipelines/orders_sync/run')
    await onSource('live')
    await pick(user, await screen.findByLabelText(/region/), 'eu')
    await toRequest(user)
    const reason = document.getElementById('reason')!
    fireEvent.change(reason, { target: { value: `${'é'.repeat(501)}  ` } })
    await user.click(start('orders_sync'))
    expect(screen.getByText('Keep it to 500 characters; this is 501.')).toBeInTheDocument()
    expect(reason).toHaveFocus()
    expect(reason).toHaveAttribute('aria-invalid', 'true')
    // 500 characters as the API counts them, though more in UTF-16.
    fireEvent.change(reason, { target: { value: '🚚'.repeat(500) } })
    await change(user, 'When and how')
    await user.type(screen.getByLabelText(/Record rate limit/), 'fast')
    await press(user, 'Next: check and start')
    expect(screen.getByLabelText(/Record rate limit/)).toHaveFocus()
    expect(screen.getByLabelText(/Record rate limit/)).toHaveAttribute('aria-invalid', 'true')
    expect(api.sent('POST', /\/run$/)).toHaveLength(0)
  })

  it('keeps what was typed when an earlier run’s parameters arrive', async () => {
    const api = fakeApi()
    api.db.stats.set('e-run-0001', stats(api.db.executions[0], { runtime_params: { region: 'eu', limit: 7 } }))
    const undo = api.fail('GET', /\/stats$/, 503)
    const { user } = await renderAt('/pipelines/orders_sync/run?from=e-run-0001')
    await onSource('live')
    const limit = await screen.findByLabelText(/^limit/)
    fireEvent.change(limit, { target: { value: '42' } })
    undo()
    await waitFor(() => expect(screen.getByLabelText(/region/)).toHaveTextContent(/^eu\b/), { timeout: 5000 })
    expect(limit).toHaveValue('42')
    await startRun(user, 'orders_sync')
    await toastSays(/started/)
    expect(api.sent('POST', /\/run$/)[0].query).toMatchObject({ region: 'eu', limit: '42' })
  })

  it('names the mode of the deployment, and sends one that was chosen', async () => {
    const api = fakeApi()
    api.db.health = systemHealth()
    const { user } = await renderAt('/pipelines/enrich_users/run')
    await onSource('live')
    fireEvent.change(await screen.findByLabelText(/^records/), { target: { value: '[{"id": 1}]' } })
    await toOptions(user)
    await waitFor(() => expect(step()).toHaveTextContent('What this deployment is set to: distributed.'))
    await press(user, 'Local')
    await press(user, 'Next: check and start')
    await user.click(start('enrich_users'))
    await toastSays(/started/)
    expect(api.sent('POST', /\/run$/)[0].query).toMatchObject({ mode: 'local' })
  })

  it('writes the curl the route takes: the query, the body, and a file for a long one', async () => {
    fakeApi()
    const { user } = await renderAt('/pipelines/orders_sync/run')
    await onSource('live')
    await pick(user, await screen.findByLabelText(/region/), 'eu')
    fireEvent.change(screen.getByLabelText(/tags/), { target: { value: `["it's"]` } })
    await toRequest(user)
    // Auth is off here, so there is no header for a token.
    expect(curl().textContent).toBe(
      `curl -X POST "$REFLOWFY_URL"'/pipelines/sales/orders_sync/run?region=eu&limit=100' \\\n  -H "Content-Type: application/json" \\\n  -d '{\n  "tags": [\n    "it'\\''s"\n  ]\n}'`,
    )
    await change(user, 'Parameters')
    fireEvent.change(screen.getByLabelText(/tags/), { target: { value: JSON.stringify(Array(300).fill('a long tag')) } })
    await toRequest(user)
    expect(curl()).toHaveTextContent('-d @body.json')
    expect(step()).toHaveTextContent(/body\.json is the [\d,]+-character body/)
    const inShort = () => screen.getByLabelText('body.json in short')
    expect(inShort().textContent).toBe('{\n  "tags": [… 300 items]\n}')
    await change(user, 'When and how')
    await press(user, 'Later')
    await toRequest(user)
    expect(JSON.parse(inShort().textContent.replace('[… 300 items]', '[]'))).toMatchObject({ pipeline_name: 'orders_sync', job_payload: { region: 'eu', tags: [] } })
    await press(user, 'Copy body.json')
    const copied = JSON.parse(await navigator.clipboard.readText()) as { job_payload: { tags: string[] } }
    expect(copied.job_payload.tags).toHaveLength(300)
  })

  it('prefills the lists and objects of an earlier run, but not a masked credential', async () => {
    const api = fakeApi()
    api.db.stats.set('e-run-0001', stats(api.db.executions[0], { runtime_params: { region: '***', tags: ['a', 'b'], filters: { vip: true } } }))
    await renderAt('/pipelines/orders_sync/run?from=e-run-0001')
    await onSource('live')
    await waitFor(() => expect(screen.getByLabelText(/tags/)).toHaveValue('["a","b"]'))
    expect(screen.getByLabelText(/filters/)).toHaveValue('{"vip":true}')
    expect(screen.getByLabelText(/region/)).toHaveTextContent('Choose…')
  })

  it('sends a list and an object in the body, and checks the object is JSON', async () => {
    const api = fakeApi()
    const { user } = await renderAt('/pipelines/orders_sync/run')
    await onSource('live')
    await pick(user, await screen.findByLabelText(/region/), 'us')
    await user.type(screen.getByLabelText(/tags/), 'hot, new')
    fireEvent.change(screen.getByLabelText(/filters/), { target: { value: '[1]' } })
    await toOptions(user)
    expect(screen.getByText('Enter a JSON object, e.g. {"region": "eu"}.')).toBeInTheDocument()
    expect(api.sent('POST', /\/run$/)).toHaveLength(0)

    fireEvent.change(screen.getByLabelText(/filters/), { target: { value: '{"vip": true}' } })
    await startRun(user, 'orders_sync')
    await toastSays('orders_sync started.')
    const [call] = api.sent('POST', /\/run$/)
    expect(call.query).toMatchObject({ region: 'us', limit: '100' })
    expect(call.body).toEqual({ tags: ['hot', 'new'], filters: { vip: true } })
  })

  it('takes a JSON list as written', async () => {
    const api = fakeApi()
    const { user } = await renderAt('/pipelines/orders_sync/run')
    await onSource('live')
    await pick(user, await screen.findByLabelText(/region/), 'eu')
    fireEvent.change(screen.getByLabelText(/tags/), { target: { value: '["a,b", "c"]' } })
    await startRun(user, 'orders_sync')
    await toastSays(/started/)
    expect(api.sent('POST', /\/run$/)[0].body).toEqual({ tags: ['a,b', 'c'] })
  })

  it('shows a push pipeline one records box, not a second records parameter', async () => {
    const api = fakeApi()
    const { user } = await renderAt('/pipelines/enrich_users/run')
    await onSource('live')
    await titled('Run enrich_users')
    expect(screen.getAllByLabelText(/^records/)).toHaveLength(1)
    fireEvent.change(screen.getByLabelText(/^records/), { target: { value: '[{"id": 1}]' } })
    await startRun(user, 'enrich_users')
    await toastSays(/started/)
    const [call] = api.sent('POST', /\/enrich_users\/run$/)
    expect(call.body).toEqual({ records: [{ id: 1 }] })
    expect(call.query).toMatchObject({ ratio: '0.5' })
  })

  it('flags a prefilled choice that is no longer offered, and a float that is not a number', async () => {
    const api = fakeApi()
    api.db.stats.set('e-run-0001', stats(api.db.executions[0], { runtime_params: { region: 'mars', limit: { nested: true } } }))
    ;(api.db.pipelines[0].parameters as unknown[]).push({ name: 'ratio', type: 'float', required: false, description: 'A ratio' })
    const { user } = await renderAt('/pipelines/orders_sync/run?from=e-run-0001')
    await onSource('live')
    await waitFor(() => expect(document.getElementById('p-region')).toHaveAttribute('aria-invalid', 'false'))
    await screen.findByText(/Filled in from execution/)
    await user.type(screen.getByLabelText(/ratio/), 'x')
    await toOptions(user)
    expect(screen.getByText('Pick one of eu, us.')).toBeInTheDocument()
    expect(screen.getByText('Enter a number, e.g. 2.5.')).toBeInTheDocument()
    expect(document.getElementById('p-limit')).toHaveValue('100')
  })

  it('shows what the API refused and lets you try again', async () => {
    const api = fakeApi()
    api.fail('POST', /\/run$/, 422, { detail: { error: 'region: field required', declared_parameters: ['region'] } })
    const { user } = await renderAt('/pipelines/orders_sync/run')
    await onSource('live')
    await pick(user, screen.getByLabelText(/region/), 'us')
    await startRun(user, 'orders_sync')
    expect(await screen.findByRole('alert')).toHaveTextContent(/region: field required/)
    expect(start('orders_sync')).toBeEnabled()
  })

  it('forgets a refusal once the form changes', async () => {
    const api = fakeApi()
    api.fail('POST', /\/run$/, 422, { detail: { error: 'refused' } })
    const { user } = await renderAt('/pipelines/orders_sync/run')
    await onSource('live')
    await pick(user, screen.getByLabelText(/region/), 'us')
    await startRun(user, 'orders_sync')
    await screen.findByRole('alert')
    await user.type(document.getElementById('reason')!, 'x')
    expect(screen.queryByRole('alert')).not.toBeInTheDocument()
    await user.click(start('orders_sync'))
    await screen.findByRole('alert')
    await change(user, 'Parameters')
    expect(screen.queryByRole('alert')).not.toBeInTheDocument()
  })

  it.each([
    ['started', 'orders_sync started.', false],
    ['refused', 'orders_sync was not started: not today', true],
  ])('only says so when it is %s after its form was closed', async (_, says, refuse) => {
    const api = fakeApi()
    if (refuse) api.fail('POST', /\/run$/, 422, { detail: { error: 'not today' } })
    const { user, router } = await renderAt('/pipelines/orders_sync/run')
    await onSource('live')
    await pick(user, screen.getByLabelText(/region/), 'us')
    // The answer waits until another form is open.
    let answer = () => {}
    const waits = new Promise<void>((r) => (answer = r))
    const real = globalThis.fetch
    globalThis.fetch = async (...a) => {
      if ((a[1] as RequestInit | undefined)?.method === 'POST') await waits
      return real(...a)
    }
    await startRun(user, 'orders_sync')
    await press(user, 'Close')
    await waitFor(() => expect(router.state.location.pathname).toBe('/pipelines'))
    await act(() => router.navigate('/pipelines/enrich_users/run'))
    fireEvent.change(await screen.findByLabelText(/^records/), { target: { value: '["typed"]' } })
    await act(async () => answer())
    await toastSays(says)
    expect(router.state.location.pathname).toBe('/pipelines/enrich_users/run')
    expect(screen.getByLabelText(/^records/)).toHaveValue('["typed"]')
  })

  it('waits for the earlier run it is filled in from, and says when it cannot be read', async () => {
    const api = fakeApi()
    api.db.pipelines[0].parameters = [{ name: 'limit', type: 'integer', required: false, default: 100, description: '' }]
    api.db.stats.set('e-run-0001', stats(api.db.executions[0], { runtime_params: { limit: 7 } }))
    const undo = api.fail('GET', /\/stats$/, 503)
    const { user } = await renderAt('/pipelines/orders_sync/run?from=e-run-0001')
    await onSource('live')
    expect(await screen.findByText(/Execution e-run-00 could not be read/)).toBeInTheDocument()
    expect(screen.queryByText(/Filled in from/)).not.toBeInTheDocument()
    await toRequest(user)
    expect(screen.getByRole('button', { name: 'That run could not be read' })).toBeDisabled()
    undo()
    await waitFor(() => expect(start('orders_sync')).toBeEnabled(), { timeout: 5000 })
    expect(screen.getByText(/Filled in from/)).toBeInTheDocument()
    expect(said('Parameters')).toHaveTextContent('limit=7')
  })

  it('says once which parameters of the earlier run were not copied', async () => {
    const api = fakeApi()
    api.db.stats.set('e-run-0001', stats(api.db.executions[0], { runtime_params: { region: 'eu', old_name: 1 } }))
    const { user } = await renderAt('/pipelines/orders_sync/run?from=e-run-0001')
    await onSource('live')
    await screen.findByText(/Filled in from/)
    expect(screen.queryByText(/^Not copied/)).not.toBeInTheDocument()
    await toOptions(user)
    expect(screen.getByText(/^Not copied/)).toHaveTextContent('orders_sync does not declare it: old_name.')
  })

  it('does not say it is filled in from a run that is gone', async () => {
    fakeApi()
    await renderAt('/pipelines/orders_sync/run?from=e-gone-001')
    await onSource('live')
    expect(await screen.findByText(/Execution e-gone-0 is not there any more/)).toBeInTheDocument()
    expect(screen.queryByText(/Filled in from/)).not.toBeInTheDocument()
  })

  it('offers and sends mixed choices as they are, and an earlier run’s empty text', async () => {
    const api = fakeApi()
    api.db.pipelines[0].parameters = [
      { name: 'verify', type: 'boolean', required: false, default: true, description: '', choices: [true, false, 'warn'] },
      { name: 'word', type: 'string', required: false, default: 'ok', description: '' },
    ]
    api.db.stats.set('e-run-0001', stats(api.db.executions[0], { runtime_params: { verify: false, word: '' } }))
    const { user } = await renderAt('/pipelines/orders_sync/run?from=e-run-0001')
    await onSource('live')
    const word = await screen.findByPlaceholderText('Empty text')
    expect(screen.getByText('Given as empty text, as in that run.')).toBeInTheDocument()
    expect(screen.getByLabelText(/^verify/)).toHaveTextContent('false')
    await pick(user, screen.getByLabelText(/^verify/), 'warn')
    await toRequest(user)
    expect(said('Parameters')).toHaveTextContent('verify=warn · word=""')
    await user.click(start('orders_sync'))
    await toastSays(/started/)
    expect(api.sent('POST', /\/run$/)[0].query).toMatchObject({ verify: 'warn', word: '' })
    expect(word).not.toBeInTheDocument()
  })

  it('goes back to the default when the empty text is given up', async () => {
    const api = fakeApi()
    api.db.pipelines[0].parameters = [{ name: 'word', type: 'string', required: false, default: 'ok', description: '' }]
    api.db.stats.set('e-run-0001', stats(api.db.executions[0], { runtime_params: { word: '' } }))
    const { user } = await renderAt('/pipelines/orders_sync/run?from=e-run-0001')
    await onSource('live')
    await user.click(await screen.findByRole('button', { name: 'Use the default: word' }))
    expect(screen.getByLabelText(/^word/)).toHaveAttribute('placeholder', 'Default: ok')
    await startRun(user, 'orders_sync')
    await toastSays(/started/)
    expect(api.sent('POST', /\/run$/)[0].query).not.toHaveProperty('word')
  })

  it('pushes a list of strings, in curly quotes too', async () => {
    const api = fakeApi()
    const { user } = await renderAt('/pipelines/enrich_users/run')
    await onSource('live')
    await user.click(screen.getByRole('button', { name: 'Insert example strings' }))
    expect(screen.getByText('Pushes 3 strings.')).toBeInTheDocument()
    fireEvent.change(screen.getByLabelText(/^records/), { target: { value: '[“29282” ,”34455”,”44444”]' } })
    expect(screen.getByText('Pushes 3 strings.')).toBeInTheDocument()
    await startRun(user, 'enrich_users')
    await waitFor(() => expect(api.sent('POST', /\/run$/)).toHaveLength(1))
    expect(api.sent('POST', /\/run$/)[0].body).toEqual({ records: ['29282', '34455', '44444'] })
  })

  it('takes parameters for a pipeline that declares none, only when it is queued', async () => {
    const api = fakeApi()
    api.db.pipelines.push(listedPipeline({ name: 'plain' }))
    const { user } = await renderAt('/pipelines/plain/run')
    await onSource('live')
    await change(user, 'When and how')
    expect(screen.queryByLabelText(/^Parameters/)).not.toBeInTheDocument()
    await press(user, 'Later')
    fireEvent.change(screen.getByLabelText(/^Parameters/), { target: { value: '{"region": "eu"}' } })
    await press(user, 'Next: check and start')
    await press(user, 'Queue run')
    await toastSays(/plain queued in the DLQ/)
    expect(api.sent('POST', /\/dlq\/schedule$/)[0].body).toMatchObject({ job_payload: { region: 'eu' } })
  })

  it('queues a push run in the DLQ', async () => {
    const api = fakeApi()
    const { user } = await renderAt('/pipelines/enrich_users/run')
    await onSource('live')
    await press(user, 'Insert example objects')
    await toOptions(user)
    await press(user, 'Later')
    await user.type(screen.getByLabelText(/Job rate limit/), '0')
    await user.type(screen.getByLabelText(/Record rate limit/), '600')
    await toRequest(user)
    await user.type(screen.getByLabelText(/^Reason/), ' price fix ')
    expect(curl()).toHaveTextContent('"record_rate_limit": 600')
    await press(user, 'Queue run')
    await toastSays(/enrich_users queued in the DLQ/)
    const [call] = api.sent('POST', /\/dlq\/schedule$/)
    expect(call.body).toMatchObject({ pipeline_name: 'enrich_users', rate_limit: 0, record_rate_limit: 600, reason: 'price fix' })
  })
})

describe('Loading records with Archaeologist', () => {
  const SOURCES = [
    { name: 'orders_archive', url: 'http://es:9200', index: 'orders-*' },
    { name: 'crm_orders', url: 'http://crm:9200', index: 'sync-{{ day }}' },
  ]
  const box = () => screen.findByRole('group', { name: 'Records from Elasticsearch' })
  const panel = () => screen.getByRole('dialog', { name: /Archaeologist/ })
  const now = () => panel().querySelector('[aria-current="step"] h3')!

  async function opened() {
    const api = fakeApi()
    api.db.searchable = SOURCES
    const at = await renderAt('/pipelines/enrich_users/run')
    await onSource('live')
    await at.user.click(within(await box()).getByRole('button', { name: 'Open Archaeologist' }))
    return { api, ...at }
  }

  async function searched() {
    const at = await opened()
    const { user } = at
    await pick(user, within(panel()).getByLabelText('Elasticsearch source'), 'orders_archive')
    await user.type(within(panel()).getByLabelText('ID field'), 'order_id')
    await user.click(within(panel()).getByRole('button', { name: 'Next: write the query' }))
    fireEvent.change(within(panel()).getByLabelText(/^Query/), { target: { value: '{"term": {"status": "failed"}}' } })
    await user.click(within(panel()).getByRole('button', { name: 'Find records' }))
    await within(panel()).findByText('2 records to load')
    return at
  }

  it('finds them in three steps, and the run starts with the search', async () => {
    const { api, user } = await searched()
    expect(now()).toHaveTextContent('Check and load')
    expect(panel()).toHaveTextContent('4 documents match. 1 repeated ID is loaded once. 1 has no order_id and is left out.')
    expect(within(within(panel()).getByRole('list', { name: 'order_id values' })).getAllByRole('listitem').map((x) => x.textContent)).toEqual(['A-1', 'A-2'])

    await user.click(within(panel()).getByRole('button', { name: 'Approve and load 2 records' }))
    // Loading starts nothing.
    expect(api.sent('POST', /run$/)).toHaveLength(0)
    expect(await box()).toHaveTextContent('2 records loaded from Elasticsearch')
    expect(screen.queryByLabelText(/^records/)).not.toBeInTheDocument()
    // The search is kept for half an hour, so the run cannot wait for later.
    await toOptions(user)
    expect(screen.queryByRole('button', { name: 'Later' })).not.toBeInTheDocument()
    expect(step()).toHaveTextContent('kept for 30 minutes')
    await toRequest(user)
    expect(curl()).toHaveTextContent('/archaeologist/run')
    expect(step()).toHaveTextContent('2 records in 1 job.')

    await user.type(document.getElementById('reason')!, 'INC-1')
    await user.click(start('enrich_users'))
    await toastSays('enrich_users started.')
    const [run] = api.sent('POST', /\/archaeologist\/run$/)
    expect(run.body).toMatchObject({
      pipeline_name: 'enrich_users',
      reason: 'INC-1',
      found: { source: 'orders_archive', index: 'orders-*', id_field: 'order_id', query: { term: { status: 'failed' } }, pit_id: 'pit-1', records: 2, digest: 'two' },
    })
    expect((run.body as { runtime_params: object }).runtime_params).not.toHaveProperty('records')
  })

  it('goes back to a step, and closes the search a new one replaces, but not the loaded one', async () => {
    const { api, user } = await searched()
    const again = async () => {
      await user.click(within(panel()).getByRole('button', { name: 'Change: Which documents' }))
      await user.click(within(panel()).getByRole('button', { name: 'Find records' }))
      await within(panel()).findByText('2 records to load')
    }
    await again()
    await user.click(within(panel()).getByRole('button', { name: /^Approve and load/ }))
    await user.click(within(await box()).getByRole('button', { name: 'Change' }))
    await again()
    expect(api.sent('POST', /search$/).map((c) => (c.body as { replaces: object | null }).replaces)).toEqual([null, { source: 'orders_archive', pit_id: 'pit-1' }, null])
  })

  it('closes a replaced search on its own source, and keeps the query while it is searched', async () => {
    const { api, user } = await searched()
    await user.click(within(panel()).getByRole('button', { name: 'Change: Where to look' }))
    await pick(user, within(panel()).getByLabelText('Elasticsearch source'), 'crm_orders')
    fireEvent.change(within(panel()).getByLabelText('Index'), { target: { value: 'crm' } })
    await user.click(within(panel()).getByRole('button', { name: 'Next: write the query' }))
    const query = within(panel()).getByLabelText(/^Query/)
    fireEvent.click(within(panel()).getByRole('button', { name: 'Find records' }))
    expect(query).toHaveAttribute('readonly')
    await within(panel()).findByText('2 records to load')
    expect(api.sent('POST', /search$/)[1].body).toMatchObject({ source: 'crm_orders', replaces: { source: 'orders_archive', pit_id: 'pit-1' } })
  })

  it('takes loaded records out again, and is not offered for a run that is queued', async () => {
    const { user } = await searched()
    await user.click(within(panel()).getByRole('button', { name: /^Approve and load/ }))
    await user.click(within(await box()).getByRole('button', { name: 'Remove' }))
    fireEvent.change(screen.getByLabelText(/^records/), { target: { value: '["a"]' } })
    await toOptions(user)
    await press(user, 'Later')
    await change(user, 'Records and parameters')
    expect(screen.getByLabelText(/^records/)).toHaveValue('["a"]')
    expect(screen.queryByRole('group', { name: 'Records from Elasticsearch' })).not.toBeInTheDocument()
  })

  it('says what is wrong with a query, here or in Elasticsearch', async () => {
    const { api, user } = await opened()
    const source = within(panel()).getByLabelText('Elasticsearch source')
    // An index with a template in it is no start; one that was typed is kept.
    await pick(user, source, 'crm_orders')
    expect(within(panel()).getByLabelText('Index')).toHaveValue('')
    await user.type(within(panel()).getByLabelText('Index'), 'mine')
    await pick(user, source, 'orders_archive')
    expect(within(panel()).getByLabelText('Index')).toHaveValue('mine')
    await user.type(within(panel()).getByLabelText('ID field'), 'id{Enter}')
    expect(now()).toHaveTextContent('Which documents')

    const query = within(panel()).getByLabelText(/^Query/)
    const find = async (text: string) => {
      fireEvent.change(query, { target: { value: text } })
      await user.click(within(panel()).getByRole('button', { name: 'Find records' }))
      return (await within(panel()).findByRole('alert')).textContent
    }
    expect(await find('{nope')).toMatch(/^Not valid JSON: /)
    expect(await find('[1]')).toMatch(/^The query must be a JSON object/)
    expect(await find('{"term": {"id": 4611686018427387905}}')).toContain('Put it in quotes')
    expect(api.sent('POST', /search$/)).toHaveLength(0)
    api.fail('POST', /search$/, 422, { detail: 'Elasticsearch refused the search: unknown query [trem]' })
    expect(await find('{"trem": {}}')).toContain('unknown query [trem]')
  })

  it('says that only the values are pushed, and how to add a source where there is none', async () => {
    await opened()
    expect(panel()).toHaveTextContent('Only its values are pushed, as a list: [2838, 2839, …].')
    cleanup()
    const api = fakeApi()
    api.db.searchable = []
    const { user } = await renderAt('/pipelines/enrich_users/run')
    await onSource('live')
    await user.click(within(await box()).getByRole('button', { name: 'Open Archaeologist' }))
    expect(panel()).toHaveTextContent(/No Elasticsearch source to search\. Add a function to sources\//)
  })

  it('is not offered where the manager does not have it', async () => {
    const api = fakeApi()
    await renderAt('/pipelines/enrich_users/run')
    await onSource('live')
    await waitFor(() => expect(api.sent('GET', /archaeologist\/sources$/)).toHaveLength(1))
    expect(screen.queryByRole('group', { name: 'Records from Elasticsearch' })).not.toBeInTheDocument()
  })

  it('is as it was left after a look at another step, loaded or not', async () => {
    const { user } = await searched()
    await user.click(within(panel()).getByRole('button', { name: 'Change: Which documents' }))
    fireEvent.change(within(panel()).getByLabelText(/^Query/), { target: { value: '{"match_all": {}}' } })
    await user.keyboard('{Escape}')
    fireEvent.change(screen.getByLabelText(/^records/), { target: { value: '["a"]' } })
    await toOptions(user)
    await change(user, 'Records and parameters')
    await user.click(within(await box()).getByRole('button', { name: 'Open Archaeologist' }))
    expect(now()).toHaveTextContent('Which documents')
    expect(within(panel()).getByLabelText(/^Query/)).toHaveValue('{"match_all": {}}')

    await user.click(within(panel()).getByRole('button', { name: 'Find records' }))
    await user.click(await within(panel()).findByRole('button', { name: /^Approve and load/ }))
    await toOptions(user)
    await change(user, 'Records and parameters')
    await user.click(within(await box()).getByRole('button', { name: 'Change' }))
    expect(now()).toHaveTextContent('Check and load')
    expect(panel()).toHaveTextContent('orders_archive · orders-* · order_id')
  })

  it('asks the same query again when the search is gone', async () => {
    const { api, user } = await searched()
    await user.click(within(panel()).getByRole('button', { name: /^Approve and load/ }))
    await toOptions(user)
    await press(user, 'Next: check and start')
    const kept = api.fail('POST', /archaeologist\/run$/, 409, { detail: 'The search is older than 30 minutes. Find the records again.' })
    await user.click(start('enrich_users'))
    expect(await within(step()).findByRole('alert')).toHaveTextContent('Find the records again. (409)')

    await change(user, 'Records and parameters')
    expect(await box()).toHaveTextContent('This search is gone: find the records again.')
    await user.click(within(await box()).getByRole('button', { name: 'Change' }))
    expect(now()).toHaveTextContent('Which documents')
    expect(within(panel()).getByLabelText(/^Query/)).toHaveValue('{"term": {"status": "failed"}}')
    await user.click(within(panel()).getByRole('button', { name: 'Find records' }))
    await user.click(await within(panel()).findByRole('button', { name: /^Approve and load/ }))
    expect(await box()).toHaveTextContent('Start the run within 30 minutes.')
    expect(within(step()).queryByRole('alert')).not.toBeInTheDocument()
    kept()
    await startRun(user, 'enrich_users')
    await toastSays('enrich_users started.')
    expect(api.sent('POST', /archaeologist\/run$/)[1].body).toMatchObject({ found: { pit_id: 'pit-2' } })
  })

  it('forgets why a search failed once it looks elsewhere, and says that a lost one did nothing', async () => {
    const { api, user } = await searched()
    const refuses = api.fail('POST', /search$/, 422, { detail: 'Elasticsearch refused the search: no such index [orders-*]' })
    await user.click(within(panel()).getByRole('button', { name: 'Change: Which documents' }))
    await user.click(within(panel()).getByRole('button', { name: 'Find records' }))
    expect(await within(panel()).findByRole('alert')).toHaveTextContent('no such index')
    await user.click(within(panel()).getByRole('button', { name: 'Change: Where to look' }))
    await user.type(within(panel()).getByLabelText('Index'), '2026')
    await user.click(within(panel()).getByRole('button', { name: 'Next: write the query' }))
    expect(within(panel()).queryByRole('alert')).not.toBeInTheDocument()

    refuses()
    // No Response can have this status: the request fails, as when the connection is lost.
    api.fail('POST', /search$/, 0)
    await user.click(within(panel()).getByRole('button', { name: 'Find records' }))
    expect((await within(panel()).findByRole('alert')).textContent).toBe('The API did not answer.')
  })

  it('takes the keyboard along from step to step', async () => {
    const { api, user } = await searched()
    const inPanel = (name: string | RegExp) => within(panel()).getByRole('button', { name })
    expect(inPanel(/^Approve and load/)).toHaveFocus()
    expect(inPanel(/^Approve and load/)).toHaveAccessibleDescription(/2 records to load/)
    await user.click(inPanel('Change: Where to look'))
    expect(within(panel()).getByLabelText('Elasticsearch source')).toHaveFocus()
    await user.click(inPanel('Next: write the query'))
    expect(within(panel()).getByLabelText(/^Query/)).toHaveFocus()
    api.fail('POST', /search$/, 503, { detail: 'Elasticsearch did not answer (ConnectionTimeout)' })
    await user.click(inPanel('Find records'))
    await within(panel()).findByRole('alert')
    expect(within(panel()).getByLabelText(/^Query/)).toHaveFocus()
  })

  it('says that the sources could not be read, and reads them again', async () => {
    const api = fakeApi()
    api.db.searchable = SOURCES
    const answers = api.fail('GET', /archaeologist\/sources$/, 502, { error: 'The manager is unavailable' })
    const { user } = await renderAt('/pipelines/enrich_users/run')
    await onSource('live')
    expect(await box()).toHaveTextContent('The sources to search could not be read. The manager is unavailable (502)')
    answers()
    await user.click(within(await box()).getByRole('button', { name: 'Try again' }))
    expect(await within(await box()).findByRole('button', { name: 'Open Archaeologist' })).toHaveFocus()
  })
})

describe('Leaving the run form', () => {
  const question = () => screen.queryByRole('dialog', { name: 'Discard what you typed?' })
  const close = () => within(screen.getByRole('dialog', { name: 'Run catalog_snapshot' })).getByRole('button', { name: 'Close' })

  it('asks once something is typed, in any step, and not after the run started', async () => {
    noApi()
    const { user, router } = await renderAt('/pipelines/catalog_snapshot/run')
    await onSource('mock')
    await toOptions(user)
    await press(user, 'Next: check and start')
    await user.type(screen.getByLabelText(/^Reason/), 'why')
    await user.click(close())
    expect(question()).toBeInTheDocument()
    await press(user, 'Keep editing')
    await waitFor(() => expect(question()).toBeNull())
    expect(screen.getByLabelText(/^Reason/)).toHaveValue('why')
    await user.click(start('catalog_snapshot'))
    await toastSays('catalog_snapshot started.')
    expect(question()).toBeNull()
    await waitFor(() => expect(router.state.location.pathname).toBe('/pipelines'))
  })

  it('closes at once with nothing typed', async () => {
    noApi()
    const { user, router } = await renderAt('/pipelines/catalog_snapshot/run')
    await onSource('mock')
    await toOptions(user)
    await user.click(close())
    expect(question()).toBeNull()
    expect(router.state.location.pathname).toBe('/pipelines')
  })
})
