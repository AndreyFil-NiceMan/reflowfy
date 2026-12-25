import { cleanup, fireEvent, screen, waitFor, within } from '@testing-library/react'
import { describe, expect, it } from 'vitest'
import { EXECUTIONS } from '../../src/api/mockData'
import { fakeApi, listedPipeline, noApi, stats, systemHealth } from './fakeApi'
import { onSource, pick, renderAt, titled, toastSays } from './render'

const start = (name: string) => screen.getByRole('button', { name: `Start ${name}` })
const curl = () => screen.getByLabelText('The same request with curl')
const request = () => screen.getByRole('heading', { name: 'Request' }).closest('aside')!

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
    const dry = await screen.findByLabelText(/^dry/)
    expect(curl()).not.toHaveTextContent('dry')
    expect(curl()).toHaveTextContent('loud=true')
    await pick(user, dry, 'false')
    expect(curl()).toHaveTextContent('dry=false')
    await pick(user, dry, 'true')
    await user.click(start('flags'))
    await waitFor(() => expect(api.sent('POST', /\/run$/)[0]?.query).toMatchObject({ dry: 'true', loud: 'true' }))
  })
})

describe('Running a pull pipeline on the mock', () => {
  it('refuses missing and bad fields, then starts the run', async () => {
    noApi()
    const { user, router } = await renderAt('/pipelines/customer_sync/run')
    await onSource('mock')
    await titled('Run customer_sync')
    expect(screen.queryByRole('alert')).not.toBeInTheDocument()

    await user.click(start('customer_sync'))
    expect(screen.getByRole('alert')).toHaveTextContent('Fix this field first: tenant.')
    expect(screen.getByText('tenant is required.')).toBeInTheDocument()
    expect(screen.getByLabelText(/tenant/)).toHaveFocus()

    await user.type(screen.getByLabelText(/Job rate limit/), '-3')
    expect(screen.getByRole('alert')).toHaveTextContent('Fix these 2 fields first: tenant, job rate limit.')
    expect(screen.getByText('Enter a number of jobs per minute, 0 for no limit, or leave it empty.')).toBeInTheDocument()
    await user.clear(screen.getByLabelText(/Job rate limit/))
    await user.type(screen.getByLabelText(/Job rate limit/), '30')
    expect(request()).toHaveTextContent('30 jobs / min (this run)')

    await pick(user, screen.getByLabelText(/tenant/), 'apac')
    await user.click(document.getElementById('p-dry_run')!)
    await user.click(screen.getByRole('button', { name: 'Local' }))
    expect(screen.getByText(/Jobs run in the manager/)).toBeInTheDocument()
    expect(request()).toHaveTextContent('local')
    expect(curl()).toHaveTextContent('tenant=apac')
    expect(curl()).toHaveTextContent('dry_run=true')
    expect(request()).toHaveTextContent('Records already sent by customer_id are dropped')
    await user.click(screen.getByRole('button', { name: 'Distributed' }))

    await user.click(start('customer_sync'))
    await toastSays('customer_sync accepted (202). Planning has started.')
    await waitFor(() => expect(router.state.location.pathname).toMatch(/^\/executions\/[0-9a-f-]+$/))
  })

  it('checks whole numbers and defaults, and shows the pipeline limit', async () => {
    noApi()
    const { user } = await renderAt('/pipelines/audit_log_archive/run')
    await onSource('mock')
    expect(request()).toHaveTextContent('240 jobs / min (pipeline)')
    const days = screen.getByLabelText(/older_than_days/)
    expect(days).toHaveValue('30')
    await user.clear(days)
    expect(curl()).not.toHaveTextContent('older_than_days')
    await user.type(days, '1.5')
    await user.click(start('audit_log_archive'))
    expect(screen.getByText('Enter a whole number, e.g. 5000.')).toBeInTheDocument()
    expect(days).toHaveAttribute('aria-invalid', 'true')
  })

  it('says a pipeline without parameters takes none, and that nothing limits it', async () => {
    noApi()
    await renderAt('/pipelines/fx_rates_ingest/run')
    await onSource('mock')
    expect(screen.getByText('This pipeline takes no parameters.')).toBeInTheDocument()
    expect(request()).toHaveTextContent('Job rate limitNoneRecord rate limitNone')
  })

  it('prefills from an earlier execution with ?from=', async () => {
    noApi()
    const from = EXECUTIONS[21]
    await renderAt(`/pipelines/returns_backfill/run?from=${from.execution_id}`)
    await onSource('mock')
    expect(screen.getByText(from.execution_id.slice(0, 8))).toBeInTheDocument()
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
    await user.click(screen.getByRole('checkbox', { name: /Run later instead/ }))
    expect(request()).toHaveTextContent('POST /dlq/schedule')
    // The DLQ takes both limits, but no mode.
    expect(screen.getByLabelText(/Job rate limit/)).toBeInTheDocument()
    expect(screen.getByLabelText(/Record rate limit/)).toBeInTheDocument()
    expect(screen.queryByRole('group', { name: 'Mode' })).not.toBeInTheDocument()
    expect(curl()).toHaveTextContent('"pipeline_name": "catalog_snapshot"')
    fireEvent.change(screen.getByLabelText('Start at'), { target: { value: '2020-01-02T03:04' } })
    await user.click(screen.getByRole('button', { name: 'Queue run' }))
    expect(screen.getByText('This time has passed. Choose a later one.')).toBeInTheDocument()
    await user.type(screen.getByLabelText(/^Reason/), 'after the freeze')
    fireEvent.change(screen.getByLabelText('Start at'), { target: { value: '2030-01-02T03:04' } })
    await user.click(screen.getByRole('button', { name: 'Queue run' }))
    await toastSays(/Queued in the DLQ for/)
    await waitFor(() => expect(router.state.location.pathname).toBe('/dlq'))
  })

  it('asks for a time when the one to run at cannot be read', async () => {
    noApi()
    const { user } = await renderAt('/pipelines/catalog_snapshot/run')
    await onSource('mock')
    await user.click(screen.getByRole('checkbox', { name: /Run later instead/ }))
    fireEvent.change(screen.getByLabelText('Start at'), { target: { value: '' } })
    await user.click(screen.getByRole('button', { name: 'Queue run' }))
    expect(screen.getByText('Choose when it should run.')).toBeInTheDocument()
    expect(screen.getByLabelText('Start at')).toHaveFocus()
    expect(screen.getByRole('button', { name: 'Queue run' })).toBeEnabled()
  })

  it('says an unknown pipeline is not found', async () => {
    noApi()
    await renderAt('/pipelines/nope/run')
    await onSource('mock')
    await titled('Pipeline not found')
    expect(screen.getByText('No pipeline named nope')).toBeInTheDocument()
  })
})

describe('Running a push pipeline on the mock', () => {
  it('checks the records and estimates the jobs', async () => {
    noApi()
    const { user, router } = await renderAt('/pipelines/order_enrichment/run')
    await onSource('mock')
    const records = screen.getByLabelText(/^records/)
    await user.click(start('order_enrichment'))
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
    expect(curl()).toHaveTextContent('"records": []')

    await user.click(screen.getByRole('button', { name: 'Insert example objects' }))
    expect(request()).toHaveTextContent('1 (3 records ÷ 100)')
    expect(curl()).toHaveTextContent('"order_id": "ORD-2026-48213"')
    await pick(user, screen.getByLabelText(/currency/), 'GBP')
    await user.click(start('order_enrichment'))
    await toastSays('order_enrichment accepted (202). Planning has started.')
    await waitFor(() => expect(router.state.location.pathname).toMatch(/^\/executions\//))
  })
})

describe('Running a pipeline on the API', () => {
  it('posts to its run path and opens the new execution', async () => {
    const api = fakeApi()
    const { user, router } = await renderAt('/pipelines/orders_sync/run?from=e-run-0001')
    await onSource('live')
    await titled('Run orders_sync')
    await waitFor(() => expect(screen.getByLabelText(/region/)).toHaveTextContent(/^eu\b/))
    await user.click(start('orders_sync'))
    await toastSays('orders_sync accepted (202). Planning has started.')
    await waitFor(() => expect(router.state.location.pathname).toBe('/executions/e-new-0003'))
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
    expect(screen.getByLabelText(/Record rate limit/)).toHaveAttribute('placeholder', 'Pipeline default: 5,000')
    expect(request()).toHaveTextContent('5,000 records / min (pipeline)')
    await user.type(screen.getByLabelText(/Job rate limit/), '30')
    await user.type(screen.getByLabelText(/Record rate limit/), '0')
    await user.type(document.getElementById('p-reason')!, 'returned')
    await user.type(document.getElementById('reason')!, 'Replay INC-1')
    expect(request()).toHaveTextContent('Job rate limit30 jobs / min (this run)Record rate limitNone (this run)ReasonReplay INC-1')
    expect(curl()).toHaveTextContent('record_rate_limit=0')
    expect(curl()).toHaveTextContent('run_reason=Replay')
    await user.click(start('orders_sync'))
    await toastSays(/accepted/)
    expect(api.sent('POST', /\/run$/)[0].query).toMatchObject({ rate_limit: '30', record_rate_limit: '0', run_reason: 'Replay INC-1', reason: 'returned' })
  })

  it('refuses a reason over 500 characters and a record limit that is no number', async () => {
    const api = fakeApi()
    const { user } = await renderAt('/pipelines/orders_sync/run')
    await onSource('live')
    await pick(user, await screen.findByLabelText(/region/), 'eu')
    const reason = document.getElementById('reason')!
    fireEvent.change(reason, { target: { value: `${'é'.repeat(501)}  ` } })
    await user.click(start('orders_sync'))
    expect(screen.getByText('Keep it to 500 characters; this is 501.')).toBeInTheDocument()
    expect(reason).toHaveFocus()
    expect(reason).toHaveAttribute('aria-invalid', 'true')
    // 500 characters as the API counts them, though more in UTF-16.
    fireEvent.change(reason, { target: { value: '🚚'.repeat(500) } })
    await user.type(screen.getByLabelText(/Record rate limit/), 'fast')
    await user.click(start('orders_sync'))
    expect(screen.getByLabelText(/Record rate limit/)).toHaveFocus()
    expect(screen.getByRole('alert')).toHaveTextContent('Fix this field first: record rate limit.')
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
    await user.click(start('orders_sync'))
    await toastSays(/accepted/)
    expect(api.sent('POST', /\/run$/)[0].query).toMatchObject({ region: 'eu', limit: '42' })
  })

  it('names the mode of the deployment, and sends one that was chosen', async () => {
    const api = fakeApi()
    api.db.health = systemHealth()
    const { user } = await renderAt('/pipelines/enrich_users/run')
    await onSource('live')
    await waitFor(() => expect(request()).toHaveTextContent('deployment default (distributed)'))
    await user.click(screen.getByRole('button', { name: 'Local' }))
    fireEvent.change(screen.getByLabelText(/^records/), { target: { value: '[{"id": 1}]' } })
    await user.click(start('enrich_users'))
    await toastSays(/accepted/)
    expect(api.sent('POST', /\/run$/)[0].query).toMatchObject({ mode: 'local' })
  })

  it('writes the curl the route takes: the query, the body, and a file for a long one', async () => {
    fakeApi()
    const { user } = await renderAt('/pipelines/orders_sync/run')
    await onSource('live')
    await pick(user, await screen.findByLabelText(/region/), 'eu')
    fireEvent.change(screen.getByLabelText(/tags/), { target: { value: `["it's"]` } })
    // Auth is off here, so there is no header for a token.
    expect(curl().textContent).toBe(
      `curl -X POST "$REFLOWFY_URL"'/pipelines/sales/orders_sync/run?region=eu&limit=100' \\\n  -H "Content-Type: application/json" \\\n  -d '{\n  "tags": [\n    "it'\\''s"\n  ]\n}'`,
    )
    fireEvent.change(screen.getByLabelText(/tags/), { target: { value: JSON.stringify(Array(300).fill('a long tag')) } })
    expect(curl()).toHaveTextContent('-d @body.json')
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
    await user.click(start('orders_sync'))
    expect(screen.getByText('Enter a JSON object, e.g. {"region": "eu"}.')).toBeInTheDocument()
    expect(api.sent('POST', /\/run$/)).toHaveLength(0)

    fireEvent.change(screen.getByLabelText(/filters/), { target: { value: '{"vip": true}' } })
    await user.click(start('orders_sync'))
    await toastSays('orders_sync accepted (202). Planning has started.')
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
    await user.click(start('orders_sync'))
    await toastSays(/accepted/)
    expect(api.sent('POST', /\/run$/)[0].body).toEqual({ tags: ['a,b', 'c'] })
  })

  it('shows a push pipeline one records box, not a second records parameter', async () => {
    const api = fakeApi()
    const { user } = await renderAt('/pipelines/enrich_users/run')
    await onSource('live')
    await titled('Run enrich_users')
    expect(screen.getAllByLabelText(/^records/)).toHaveLength(1)
    fireEvent.change(screen.getByLabelText(/^records/), { target: { value: '[{"id": 1}]' } })
    await user.click(start('enrich_users'))
    await toastSays(/accepted/)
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
    await screen.findByText(/Prefilled from execution/)
    await user.type(screen.getByLabelText(/ratio/), 'x')
    await user.click(start('orders_sync'))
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
    await user.click(start('orders_sync'))
    await waitFor(() => expect(screen.getByRole('region', { name: 'Notifications' })).toHaveTextContent(/region: field required/))
    expect(start('orders_sync')).toBeEnabled()
  })

  it('pushes a list of strings, in curly quotes too', async () => {
    const api = fakeApi()
    const { user } = await renderAt('/pipelines/enrich_users/run')
    await onSource('live')
    await user.click(screen.getByRole('button', { name: 'Insert example strings' }))
    expect(screen.getByText('Pushes 3 strings.')).toBeInTheDocument()
    fireEvent.change(screen.getByLabelText(/^records/), { target: { value: '[“29282” ,”34455”,”44444”]' } })
    expect(screen.getByText('Pushes 3 strings.')).toBeInTheDocument()
    await user.click(start('enrich_users'))
    await waitFor(() => expect(api.sent('POST', /\/run$/)).toHaveLength(1))
    expect(api.sent('POST', /\/run$/)[0].body).toEqual({ records: ['29282', '34455', '44444'] })
  })

  it('queues a push run in the DLQ', async () => {
    const api = fakeApi()
    api.db.pipelines.push(listedPipeline({ name: 'plain' }))
    const plain = await renderAt('/pipelines/plain/run')
    await onSource('live')
    await plain.user.click(await screen.findByRole('checkbox', { name: /Run later instead/ }))
    plain.unmount()

    const { user, router } = await renderAt('/pipelines/enrich_users/run')
    await onSource('live')
    await user.click(screen.getByRole('button', { name: 'Insert example objects' }))
    await user.click(screen.getByRole('checkbox', { name: /Run later instead/ }))
    await user.type(screen.getByLabelText(/Job rate limit/), '0')
    await user.type(screen.getByLabelText(/Record rate limit/), '600')
    await user.type(screen.getByLabelText(/^Reason/), ' price fix ')
    expect(curl()).toHaveTextContent('"record_rate_limit": 600')
    await user.click(screen.getByRole('button', { name: 'Queue run' }))
    await waitFor(() => expect(router.state.location.pathname).toBe('/dlq'))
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
    const { api, user, router } = await searched()
    expect(now()).toHaveTextContent('Check and load')
    expect(panel()).toHaveTextContent('4 documents match. 1 repeated ID is loaded once. 1 has no order_id and is left out.')
    expect(within(within(panel()).getByRole('list', { name: 'order_id values' })).getAllByRole('listitem').map((x) => x.textContent)).toEqual(['A-1', 'A-2'])

    await user.click(within(panel()).getByRole('button', { name: 'Approve and load 2 records' }))
    // Loading starts nothing.
    expect(api.sent('POST', /run$/)).toHaveLength(0)
    expect(await box()).toHaveTextContent('2 records loaded from Elasticsearch')
    expect(screen.queryByLabelText(/^records/)).not.toBeInTheDocument()
    expect(request()).toHaveTextContent('POST /archaeologist/run')
    expect(request()).toHaveTextContent('1 (2 records ÷ 50)')

    await user.type(document.getElementById('reason')!, 'INC-1')
    await user.click(start('enrich_users'))
    await waitFor(() => expect(router.state.location.pathname).toBe('/executions/e-new-0003'))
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

  it('takes loaded records out again, and does not queue them for later', async () => {
    const { user } = await searched()
    await user.click(within(panel()).getByRole('button', { name: /^Approve and load/ }))
    await user.click(screen.getByRole('checkbox', { name: /Run later instead/ }))
    expect(screen.queryByRole('group', { name: 'Records from Elasticsearch' })).not.toBeInTheDocument()
    expect(screen.getByText(/cannot wait in the DLQ/)).toBeInTheDocument()
    await user.click(screen.getByRole('checkbox', { name: /Run later instead/ }))
    await user.click(within(await box()).getByRole('button', { name: 'Remove' }))
    expect(screen.getByLabelText(/^records/)).toBeInTheDocument()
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
})
