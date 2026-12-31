import { act, screen, waitFor, within } from '@testing-library/react'
import { describe, expect, it, vi } from 'vitest'
import { PIPELINES } from '../../src/api/mockData'
import { ago, execution, fakeApi, history, listedPipeline, noApi, pipelineHistory } from './fakeApi'
import { onSource, pick, renderAt, renderPipelines, titled } from './render'

const folders = () => screen.getAllByRole('button', { name: /, \d+ pipelines?$/ }).map((b) => b.getAttribute('aria-label')!.split(',')[0])
const row = (name: string) => screen.getByRole('link', { name }).closest('tr')!
const state = (name: RegExp) => within(screen.getByRole('group', { name: 'State' })).getByRole('button', { name })

describe('Pipelines on the mock', () => {
  it('groups them by folder and filters by state, source, destination and text', async () => {
    noApi()
    const { user } = await renderPipelines('mock')
    await titled('Pipelines')
    expect(screen.getByText(`${PIPELINES.length} in 5 folders`)).toBeInTheDocument()
    expect(folders()).toEqual(['crm', 'finance', 'ops', 'orders', 'search'])
    expect(screen.getAllByText('On demand').length).toBeGreaterThan(0)
    expect(row('customer_sync')).toHaveTextContent('1 of 2 paused')

    // From and to: only icons, named when pointed at.
    const from = within(row('customer_sync')).getByRole('img', { name: 'PostgreSQL' })
    expect(within(row('customer_sync')).getByRole('img', { name: 'HTTP API' })).toBeInTheDocument()
    expect(screen.queryByText('PostgreSQL')).not.toBeInTheDocument()
    await user.hover(from)
    expect(await screen.findByText('PostgreSQL')).toBeInTheDocument()
    await user.unhover(from)

    // Failing: jobs of its last run failed, also while that run goes on.
    expect(state(/^Failing/)).toHaveTextContent('Failing2')
    await user.click(state(/^Failing/))
    expect(folders()).toEqual(['crm', 'orders'])
    expect(row('customer_sync')).toHaveTextContent(/Running.*jobs failed/)
    expect(screen.queryByText('contact_dedup')).not.toBeInTheDocument()
    await user.click(state(/^Schedule paused/))
    expect(folders()).toEqual(['crm'])
    await user.click(state(/^All/))

    await pick(user, screen.getByRole('combobox', { name: 'Source' }), 'push')
    expect(folders()).toEqual(['crm', 'orders'])
    await pick(user, screen.getByRole('combobox', { name: 'Destination' }), 'pipeline')
    expect(folders()).toEqual(['crm'])
    expect(state(/^All/)).toHaveTextContent('All1')
    await user.click(screen.getByRole('button', { name: 'Clear filters' }))
    expect(folders()).toHaveLength(5)

    await user.type(screen.getByRole('textbox', { name: 'Filter pipelines' }), 'nothing-like-this')
    expect(screen.getByText('No pipeline matches')).toBeInTheDocument()
    await user.click(screen.getAllByRole('button', { name: 'Clear filters' })[1])
    await user.type(screen.getByRole('textbox', { name: 'Filter pipelines' }), 'kafka')
    await waitFor(() => expect(screen.queryByText('customer_sync')).not.toBeInTheDocument())
  })

  it('starts with every folder closed, says what is wrong in one, and remembers the open ones', async () => {
    noApi()
    const { user, unmount } = await renderAt('/pipelines')
    await onSource('mock')
    expect(folders()).toHaveLength(5)
    expect(document.querySelectorAll('.pipeline-row')).toHaveLength(0)
    const crm = () => screen.getByRole('button', { name: 'crm, 2 pipelines' })
    expect(crm()).toHaveTextContent(/^crm2 pipelines$/)
    expect(crm().closest('tr')).toHaveTextContent('1 failing1 running')

    // A filter finds what is in a closed folder too.
    await user.type(screen.getByRole('textbox', { name: 'Filter pipelines' }), 'customer')
    expect(row('customer_sync')).toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: 'Clear filters' }))
    expect(screen.queryByRole('link', { name: 'customer_sync' })).not.toBeInTheDocument()

    await user.click(crm())
    expect(row('customer_sync')).toBeInTheDocument()
    unmount()
    await renderAt('/pipelines')
    await onSource('mock')
    expect(row('customer_sync')).toBeInTheDocument()
    expect(screen.queryByRole('link', { name: 'orders_to_kafka' })).not.toBeInTheDocument()
    // With one still closed, the button opens the rest.
    await user.click(screen.getByRole('button', { name: 'Open all folders' }))
    expect(row('orders_to_kafka')).toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: 'Close all folders' }))
    expect(screen.queryByRole('link', { name: 'customer_sync' })).not.toBeInTheDocument()
  })

  it('leaves the description of a pipeline to its panel', async () => {
    noApi()
    const { user } = await renderPipelines('mock')
    const { description } = PIPELINES.find((p) => p.name === 'customer_sync')!
    expect(screen.queryByText(description)).not.toBeInTheDocument()
    await user.click(screen.getByRole('link', { name: 'customer_sync' }))
    expect(within(await screen.findByRole('dialog', { name: 'customer_sync' })).getByText(description)).toBeInTheDocument()
  })

  it('opens a pipeline in a panel over the list, which stays as it was', async () => {
    noApi()
    const { user, router } = await renderPipelines('mock')
    await user.type(screen.getByRole('textbox', { name: 'Filter pipelines' }), 'orders')
    await user.click(screen.getByText('orders_to_kafka'))
    expect(router.state.location.pathname).toBe('/pipelines/orders_to_kafka')
    const panel = await screen.findByRole('dialog', { name: 'orders_to_kafka' })
    await titled('orders_to_kafka')
    await user.click(within(panel).getByRole('button', { name: 'Close' }))
    await waitFor(() => expect(screen.queryByRole('dialog')).toBeNull())
    expect(router.state.location.pathname).toBe('/pipelines')
    expect(screen.getByRole('textbox', { name: 'Filter pipelines' })).toHaveValue('orders')

    await user.click(within(row('orders_to_kafka')).getAllByRole('cell')[1])
    expect(router.state.location.pathname).toBe('/pipelines/orders_to_kafka')
    await act(async () => router.navigate('/pipelines'))
    await user.click(await screen.findByRole('link', { name: 'Create run of orders_to_kafka' }))
    expect(router.state.location.pathname).toBe('/pipelines/orders_to_kafka/run')
    // The list stays as it was under the panel that runs it.
    await user.click(within(await screen.findByRole('dialog', { name: 'Run orders_to_kafka' })).getByRole('button', { name: 'Close' }))
    expect(router.state.location.pathname).toBe('/pipelines')
    expect(screen.getByRole('textbox', { name: 'Filter pipelines', hidden: true })).toHaveValue('orders')
  })
})

describe('Pipelines on the API', () => {
  it('lists what the API registered, never run here', async () => {
    const api = fakeApi()
    api.db.executions = api.db.executions.filter((e) => e.pipeline_name !== 'enrich_users')
    await renderPipelines('live')
    await screen.findByText('orders_sync')
    expect(screen.getByText('enrich_users')).toBeInTheDocument()
    expect(row('enrich_users')).toHaveTextContent('Never run')
    expect(row('orders_sync')).not.toHaveTextContent('Never run')
  })
})

describe('Pipelines and what the list in hand leaves out', () => {
  it('finds the last run of a pipeline behind 230 newer ones', async () => {
    const api = fakeApi()
    api.db.executions = [
      ...Array.from({ length: 230 }, (_, i) => execution({ execution_id: `e-busy-${i}`, state: 'completed', created_at: ago(i / 10) })),
      execution({ execution_id: 'e-daily', pipeline_name: 'enrich_users', state: 'failed', created_at: ago(600) }),
    ]
    await renderPipelines('live')
    await waitFor(() => expect(row('enrich_users')).toHaveTextContent('Failed'))
    expect(row('enrich_users')).not.toHaveTextContent('Never run')
  })

  it('reads the last runs again after a failed read, and says none is known until then', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true })
    try {
      const api = fakeApi()
      api.db.executions = [
        ...Array.from({ length: 230 }, (_, i) => execution({ execution_id: `e-busy-${i}`, state: 'completed', created_at: ago(i / 10) })),
        execution({ execution_id: 'e-daily', pipeline_name: 'enrich_users', state: 'failed', created_at: ago(600) }),
      ]
      let down = true
      const answer = api.fetch.getMockImplementation() as typeof fetch
      api.fetch.mockImplementation((url: string, init?: RequestInit) =>
        down && String(url).includes('latest=true') ? Promise.resolve(new Response('{"detail":"The manager is unavailable"}', { status: 502 })) : answer(url, init),
      )
      await renderPipelines('live')
      expect(await screen.findByText('Some last runs could not be read: The manager is unavailable')).toBeInTheDocument()
      expect(row('enrich_users')).toHaveTextContent('Not read')
      expect(state(/^Never run/)).toHaveTextContent(/run$/)
      down = false
      await act(() => vi.advanceTimersByTimeAsync(15_000))
      await waitFor(() => expect(row('enrich_users')).toHaveTextContent('Failed'))
      expect(screen.queryByRole('alert')).toBeNull()
    } finally {
      vi.useRealTimers()
    }
  })

  it('counts a pipeline as running while an older run of it is open', async () => {
    const api = fakeApi()
    api.db.executions = [
      execution({ execution_id: 'e-long', created_at: ago(20) }),
      execution({ execution_id: 'e-short', state: 'completed', created_at: ago(2), completed_at: ago(1) }),
    ]
    const { user } = await renderPipelines('live')
    await waitFor(() => expect(row('orders_sync')).toHaveTextContent('Completed2 min ago1 older run open'))
    await user.click(state(/^Running/))
    expect(state(/^Running/)).toHaveTextContent('Running1')
    expect(row('orders_sync')).toBeInTheDocument()
  })

  it('shows every destination of a list, and finds it by each', async () => {
    const api = fakeApi()
    api.db.pipelines = [
      listedPipeline({ name: 'both', destination: { type: 'KafkaDestination, S3Destination' } }),
      listedPipeline({ name: 'twice', destination: { type: 'RabbitMQDestination, RabbitMQDestination' } }),
      listedPipeline({ name: 'one', destination: { type: 'KafkaDestination' } }),
    ]
    const { user } = await renderPipelines('live')
    await screen.findByText('both')
    expect(within(row('both')).getByRole('img', { name: 'Several destinations: Kafka, S3' })).toBeInTheDocument()
    const filter = screen.getByRole('combobox', { name: 'Destination' })
    await pick(user, filter, 'S3Destination')
    expect(screen.queryByText('one')).toBeNull()
    expect(row('both')).toBeInTheDocument()
    await pick(user, filter, 'RabbitMQDestination')
    expect(row('twice')).toBeInTheDocument()
    await pick(user, filter, 'KafkaDestination')
    expect(row('both')).toBeInTheDocument()
    expect(row('one')).toBeInTheDocument()
  })

  it('shows what of the project did not load, in the list and on the page of a missing one', async () => {
    const api = fakeApi()
    api.db.problems = ["pipelines/broken.py: ModuleNotFoundError: No module named 'pandaz'", 'pipelines/b.py: two pipelines are named orders']
    const { router, user } = await renderPipelines('live')
    const said = await screen.findByText(/No module named 'pandaz'/)
    expect(said.closest('[role=alert]')).toHaveTextContent('2 problems in the project’s files.')
    await user.type(screen.getByLabelText('Filter pipelines'), 'broken')
    expect(screen.getByText(/see the errors above/)).toBeInTheDocument()

    await act(async () => router.navigate('/pipelines/broken'))
    expect(await screen.findByText('It may be in one of the files that did not load.')).toBeInTheDocument()

    api.db.problems = api.db.problems.slice(0, 1)
    await act(async () => router.navigate('/pipelines'))
    expect(await screen.findByText(/2 problems|One problem/)).toBeInTheDocument()
  })
})

describe('Pipelines with history', () => {
  it('shows how each one went over 7 days, from one read', async () => {
    const api = fakeApi()
    api.db.history = history({
      pipelines: [
        pipelineHistory('orders_sync', { runs: 1000, runs_by_state: { completed: 999, failed: 1 }, success_rate: 0.9996, job_p95_ms: 2000 }),
        // Jobs of a run still going: no finished run to rate.
        pipelineHistory('enrich_users', { runs: 0, runs_by_state: {}, success_rate: null, job_p95_ms: 20 }),
      ],
    })
    await renderPipelines('live')
    // Rounded down: 100% would say that no run failed.
    await waitFor(() => expect(row('orders_sync')).toHaveTextContent('99.9%'))
    expect(within(row('orders_sync')).getByTitle('999 of 1,000 runs completed')).toBeInTheDocument()
    expect(row('enrich_users')).toHaveTextContent('No finished run')
    // One read for the rates, and one as far back as the history goes for the last runs.
    const days = api.sent('GET', /^\/analytics\/pipelines$/).map((r) => Math.round((Date.now() - Date.parse(r.query.from)) / 86_400_000))
    expect(days.sort((a, b) => a - b)).toEqual([7, 30])
  })

  it('takes the last run from the history once Postgres has purged it', async () => {
    const api = fakeApi()
    api.db.pipelines.push(listedPipeline({ name: 'plain' }))
    // Postgres keeps a failed run longer than those that went well after it.
    api.db.executions = [execution({ execution_id: 'e-old', state: 'failed', jobs_failed: 2, created_at: ago(60 * 24 * 5), completed_at: ago(60 * 24 * 5 - 1) })]
    api.db.history = history({
      pipelines: [
        pipelineHistory('orders_sync', { last_run_at: ago(60 * 24 * 2), last_state: 'completed' }),
        pipelineHistory('enrich_users', { last_run_at: ago(60 * 24 * 3), last_state: 'failed' }),
      ],
    })
    const { user } = await renderPipelines('live')
    await waitFor(() => expect(row('enrich_users')).toHaveTextContent('Failed3 d ago'))
    expect(row('orders_sync')).toHaveTextContent('Completed2 d ago')
    expect(row('orders_sync')).not.toHaveTextContent('jobs failed')
    // The history answers for 30 days, so no more is said.
    expect(row('plain')).toHaveTextContent('No run in 30 days')
    expect(state(/^Failing/)).toHaveTextContent('Failing1')
    expect(state(/^No runs/)).toHaveAttribute('title', 'No run in 30 days')
    await user.click(state(/^No runs/))
    expect(screen.getAllByRole('link', { name: /^Create run / })).toHaveLength(1)
    expect(row('plain')).toBeInTheDocument()
  })

  it('does not call a pipeline without runs while the history cannot say', async () => {
    const api = fakeApi()
    api.db.executions = []
    api.db.history = history()
    api.fail('GET', /^\/analytics\/pipelines$/, 503, { detail: 'ClickHouse did not answer' })
    await renderPipelines('live')
    expect(await screen.findByText('Some last runs could not be read: ClickHouse did not answer')).toBeInTheDocument()
    expect(within(row('enrich_users')).getAllByText('Not read')).toHaveLength(2)
    expect(state(/^No runs/)).toHaveTextContent(/runs$/)
  })

  it('reads the rates again while the page is open, and keeps them when that fails', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true })
    try {
      const api = fakeApi()
      api.db.history = history({ pipelines: [pipelineHistory('orders_sync', { runs: 0, runs_by_state: {}, success_rate: null })] })
      await renderPipelines('live')
      await waitFor(() => expect(row('orders_sync')).toHaveTextContent('No finished run'))
      api.db.history.pipelines = [pipelineHistory('orders_sync', { success_rate: 0.5 })]
      await act(() => vi.advanceTimersByTimeAsync(30_000))
      await waitFor(() => expect(row('orders_sync')).toHaveTextContent('50%'))
      api.fail('GET', /^\/analytics\/pipelines$/, 503, { detail: 'ClickHouse did not answer' })
      await act(() => vi.advanceTimersByTimeAsync(30_000))
      expect(await screen.findByRole('alert')).toHaveTextContent('Success rates could not be read again: ClickHouse did not answer')
      expect(row('orders_sync')).toHaveTextContent('50%')
    } finally {
      vi.useRealTimers()
    }
  })

  it('says so when the rates cannot be read, and keeps the list', async () => {
    const api = fakeApi()
    api.db.history = history()
    api.fail('GET', /^\/analytics\/pipelines$/, 503, { detail: 'ClickHouse did not answer' })
    await renderPipelines('live')
    expect(await screen.findByRole('alert')).toHaveTextContent('Success rates could not be read: ClickHouse did not answer')
    expect(row('orders_sync')).toHaveTextContent('Not read')
  })

  it('has no such column without history', async () => {
    fakeApi()
    await renderPipelines('live')
    await screen.findByText('orders_sync')
    expect(screen.queryByText(/^Success/)).toBeNull()
  })
})

describe('A pipeline without a run route', () => {
  it('has no Run button, in the list or the palette', async () => {
    const api = fakeApi()
    api.db.pipelines[0].run_path = null
    const { user } = await renderPipelines('live')
    await waitFor(() => expect(row('orders_sync')).toHaveTextContent('No run route'))
    expect(within(row('orders_sync')).queryByRole('link', { name: 'Create run of orders_sync' })).toBeNull()
    expect(screen.getByRole('link', { name: 'Create run of enrich_users' })).toBeInTheDocument()

    await user.keyboard('{Control>}k{/Control}')
    await user.type(await screen.findByRole('combobox', { name: /Search/ }), 'orders_sync')
    await waitFor(() => expect(screen.getAllByRole('option').length).toBeGreaterThan(0))
    expect(screen.queryByRole('option', { name: /Run orders_sync/ })).toBeNull()
  })

  it('says so in its settings, with limits worked out for each run', async () => {
    const api = fakeApi()
    Object.assign(api.db.pipelines[0], { run_path: null, computes_rate_limit: true, computes_record_rate_limit: true, end_hooks: [] })
    const { user } = await renderAt('/pipelines/orders_sync')
    await onSource('live')
    await user.click(await screen.findByRole('tab', { name: /Configuration/ }))
    const settings = (await screen.findByRole('heading', { name: 'Settings' })).closest('section')!
    expect(settings).toHaveTextContent('Decided for each run (define_rate_limit)')
    expect(settings).toHaveTextContent('Decided for each run (define_record_rate_limit)')
    expect(settings).toHaveTextContent('End hookNone')
    expect(settings).toHaveTextContent('The API cannot run orders_sync')
  })
})
