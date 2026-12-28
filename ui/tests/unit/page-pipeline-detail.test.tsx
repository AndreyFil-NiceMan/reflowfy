import { act, cleanup, screen, waitFor, within } from '@testing-library/react'
import type { UserEvent } from '@testing-library/user-event'
import { describe, expect, it } from 'vitest'
import { clock } from '../../src/lib/format'
import { ago, execution, fakeApi, history, noApi } from './fakeApi'
import { onSource, renderAt, titled, toastSays } from './render'

const section = (name: string) => screen.getByRole('heading', { name, level: 3 }).closest('section')!
/** The small form under Pause, over the pipeline's own panel. */
const pauseForm = () => screen.getByRole('dialog', { name: /^Pause / })
const tab = (user: UserEvent, name: RegExp) => user.click(screen.getByRole('tab', { name }))

describe('A pipeline on the mock', () => {
  it('shows what a job does, its class, settings, history and recent runs', async () => {
    noApi()
    const { user } = await renderAt('/pipelines/orders_to_kafka')
    await onSource('mock')
    await titled('orders_to_kafka')
    expect(section('What a job does')).toHaveTextContent('elastic')
    expect(section('Recent runs')).toHaveTextContent('Records out')
    expect(screen.getByRole('dialog')).toHaveTextContent(/Succeeded, 7 days\d/)

    await tab(user, /Configuration/)
    expect(screen.getByText('reflowfy test orders_to_kafka')).toBeInTheDocument()
    // The API does not send a pipeline's code, so the page must not show any as if it did.
    expect(screen.queryByText('Pipeline class')).not.toBeInTheDocument()
    expect(document.body).not.toHaveTextContent('class OrdersToKafkaPipeline')
    expect(section('Settings')).toHaveTextContent('600 jobs / min')
    expect(section('Settings')).toHaveTextContent('On, by order_id')
    expect(section('Settings')).toHaveTextContent('2 retries')
    expect(section('Settings')).toHaveTextContent('on_execution_complete, on_execution_failed')
    expect(section('Parameters')).toHaveTextContent('active | inactive | all')

    await tab(user, /Performance/)
    expect(section('Slowest steps')).toHaveTextContent('p95')
    expect(section('Job attempts per day')).toHaveTextContent('attempts')

    await user.click(within(screen.getByRole('group', { name: 'Time range' })).getByRole('button', { name: '24 h' }))
    expect(screen.getByRole('heading', { name: 'Job attempts per hour' })).toBeInTheDocument()
  })

  it('pauses a schedule with a reason, and goes back without pausing', async () => {
    noApi()
    const { user } = await renderAt('/pipelines/orders_to_kafka?tab=schedules')
    await onSource('mock')
    await user.click(within(section('Schedules')).getByRole('button', { name: /Pause/ }))
    await user.click(within(pauseForm()).getByRole('button', { name: 'Cancel' }))

    await user.click(within(section('Schedules')).getByRole('button', { name: /Pause/ }))
    await user.type(within(pauseForm()).getByLabelText(/Reason/), 'maintenance')
    await user.click(within(pauseForm()).getByRole('button', { name: 'Pause' }))
    await toastSays('1 schedule paused. Manual runs still work.')
    await waitFor(() => expect(section('Schedules')).toHaveTextContent('maintenance'))

    await user.click(within(section('Schedules')).getByRole('button', { name: /Resume/ }))
    await toastSays(/nightly resumed/)
  })

  it('shows a push pipeline with its records parameter and no schedules', async () => {
    noApi()
    const { user } = await renderAt('/pipelines/order_enrichment?tab=configuration')
    await onSource('mock')
    expect(section('Parameters')).toHaveTextContent('plus records, the pushed list')
    expect(section('Parameters')).toHaveTextContent('The pushed records, split into jobs of 100.')
    expect(section('Settings')).toHaveTextContent('PushPipeline, 100 records per job')
    expect(section('Settings')).toHaveTextContent('Off (duplicates allowed)')
    expect(section('Settings')).toHaveTextContent('Off: failed jobs stay failed')
    expect(section('Settings')).toHaveTextContent('Record rate limit3,000 records / min')
    await tab(user, /Schedules/)
    expect(section('Schedules')).toHaveTextContent('Runs only on demand.')
  })

  it('says when a pipeline takes no parameters', async () => {
    noApi()
    await renderAt('/pipelines/fx_rates_ingest?tab=configuration')
    await onSource('mock')
    expect(section('Parameters')).toHaveTextContent('This pipeline takes no parameters.')
  })

  it('asks for the history level when it is off', async () => {
    noApi()
    const { store, user } = await renderAt('/pipelines/customer_sync?tab=performance')
    await onSource('mock')
    act(() => store.setLevel('live'))
    await waitFor(() => expect(section('History')).toHaveTextContent('Needs analytics (ClickHouse history)'))
    await tab(user, /Schedules/)
    expect(section('Schedules')).toHaveTextContent('Paused')
    await tab(user, /Overview/)
    expect(screen.queryByText(/^Succeeded/)).toBeNull()
  })

  it('says an unknown pipeline is not found', async () => {
    noApi()
    await renderAt('/pipelines/nope')
    await onSource('mock')
    expect(await screen.findByText('No pipeline named nope')).toBeInTheDocument()
    expect(screen.getByText('No file of the project registers it.')).toBeInTheDocument()
  })
})

describe('A pipeline on the API', () => {
  it('pauses and resumes its schedule through the API', async () => {
    const api = fakeApi()
    const { user } = await renderAt('/pipelines/orders_sync?tab=schedules')
    await onSource('live')
    await titled('orders_sync')
    await waitFor(() => expect(section('Schedules')).toHaveTextContent('nightly'))
    expect(within(section('Schedules')).queryByRole('link')).toBeNull() // it has not run yet

    await user.click(within(section('Schedules')).getByRole('button', { name: /Pause/ }))
    await user.click(within(pauseForm()).getByRole('button', { name: 'Pause' }))
    await toastSays('1 schedule paused. Manual runs still work.')
    expect(api.sent('POST', /\/schedules\/orders_sync\/nightly\/pause$/)).toHaveLength(1)
    await waitFor(() => expect(section('Schedules')).toHaveTextContent('No reason given'))

    api.fail('POST', /\/resume$/, 404, { detail: 'No such schedule' })
    await user.click(within(section('Schedules')).getByRole('button', { name: /Resume/ }))
    await waitFor(() => expect(screen.getByRole('region', { name: 'Notifications' })).toHaveTextContent(/No such schedule/))
  })

  it('leaves out a schedule its code no longer declares', async () => {
    const api = fakeApi()
    api.db.schedules.unshift({ ...api.db.schedules[0], schedule_name: 'old_name', enabled: false, next_run_at: '2026-12-01T03:00:00' })
    await renderAt('/pipelines/orders_sync?tab=schedules')
    await onSource('live')
    await waitFor(() => expect(section('Schedules')).toHaveTextContent('nightly'))
    expect(section('Schedules')).not.toHaveTextContent('old_name')
  })

  it('reports a pause the API refused', async () => {
    const api = fakeApi()
    api.fail('POST', /\/pause$/, 502, {})
    const { user } = await renderAt('/pipelines/orders_sync?tab=schedules')
    await onSource('live')
    await waitFor(() => expect(section('Schedules')).toHaveTextContent('nightly'))
    await user.click(within(section('Schedules')).getByRole('button', { name: /Pause/ }))
    await user.click(within(pauseForm()).getByRole('button', { name: 'Pause' }))
    await waitFor(() => expect(screen.getByRole('region', { name: 'Notifications' })).not.toBeEmptyDOMElement())
  })

  it('lists its own runs, however many newer ones other pipelines have', async () => {
    const api = fakeApi()
    api.db.executions = [
      ...Array.from({ length: 230 }, (_, i) => execution({ execution_id: `e-busy-${i}`, state: 'completed', created_at: ago(i / 10) })),
      execution({ execution_id: 'e-daily', pipeline_name: 'enrich_users', state: 'completed', created_at: ago(600), completed_at: ago(598) }),
    ]
    await renderAt('/pipelines/enrich_users')
    await onSource('live')
    await waitFor(() => expect(section('Recent runs')).toHaveTextContent('Completed'))
    expect(section('Recent runs')).not.toHaveTextContent('Never run')
  })

  it('counts over the newest runs, and says when they cannot be read', async () => {
    const api = fakeApi()
    api.db.executions = Array.from({ length: 60 }, (_, i) => execution({ execution_id: `e-${i}`, state: 'completed', created_at: ago(i), completed_at: ago(i) }))
    const { router, user } = await renderAt('/pipelines/orders_sync')
    await onSource('live')
    await waitFor(() => expect(within(section('Recent runs')).getAllByRole('row')).toHaveLength(6))
    expect(screen.getByRole('dialog')).toHaveTextContent('typical of the last 50')
    await user.click(screen.getByRole('button', { name: /More runs/ }))
    expect(section('Runs')).toHaveTextContent('Newest 50')
    expect(within(section('Runs')).getAllByRole('row')).toHaveLength(51)
    expect(within(section('Runs')).getByRole('link', { name: /Open in Executions/ })).toHaveAttribute('href', '/executions?pipeline=orders_sync')

    await act(async () => router.navigate('/pipelines/enrich_users'))
    await waitFor(() => expect(section('Recent runs')).toHaveTextContent('Never run. Use Run to start one.'))
    api.fail('GET', /^\/executions\/page$/, 500, { detail: 'Internal Server Error' })
    await act(async () => router.navigate('/pipelines/orders_sync'))
    await waitFor(() => expect(section('Recent runs')).toHaveTextContent('The runs could not be read: Internal Server Error'))
  })

  it('says a pipeline that never ran has no runs', async () => {
    const api = fakeApi()
    api.db.executions = []
    await renderAt('/pipelines/enrich_users')
    await onSource('live')
    await titled('enrich_users')
    expect(section('Recent runs')).toHaveTextContent('Never run. Use Run to start one.')
    expect(screen.getByRole('dialog')).toHaveTextContent('Last runNever run')
  })

  it('shows the source, how each step runs and the destination the API describes', async () => {
    fakeApi()
    const { user } = await renderAt('/pipelines/orders_sync')
    await onSource('live')
    await titled('orders_sync')
    const chain = section('What a job does')
    expect(chain).toHaveTextContent('SqlSource')
    expect(chain).toHaveTextContent('query=SELECT * FROM orders')
    expect(chain).toHaveTextContent('add_taxbatch')
    expect(chain).toHaveTextContent('stampper record')
    expect(chain).toHaveTextContent('KafkaDestination')
    await tab(user, /Configuration/)
    expect(screen.getByText('on_execution_complete, on_execution_failed')).toBeInTheDocument()
  })
})

describe('The last run of a pipeline in its panel', () => {
  const header = () => screen.getByRole('dialog').querySelector('[data-slot=sheet-description]')

  it('is the one the list shows, however many newer ones other pipelines have', async () => {
    const api = fakeApi()
    api.db.executions = [
      ...Array.from({ length: 230 }, (_, i) => execution({ execution_id: `e-busy-${i}`, state: 'completed', created_at: ago(i / 10) })),
      execution({ execution_id: 'e-daily', pipeline_name: 'enrich_users', state: 'failed', created_at: ago(600), completed_at: ago(598) }),
    ]
    await renderAt('/pipelines/enrich_users')
    await onSource('live')
    await waitFor(() => expect(header()).toHaveTextContent('Failed'))
  })

  it('comes from its schedule once the run is purged and there is no history', async () => {
    const api = fakeApi()
    api.db.executions = []
    api.db.schedules[0].last_execution_id = 'sched-gone'
    await renderAt('/pipelines/orders_sync')
    await onSource('live')
    await titled('orders_sync')
    await waitFor(() => expect(section('Recent runs')).toHaveTextContent('No run is kept any more: the last was 22 h ago.'))
    expect(screen.getByRole('dialog')).toHaveTextContent('Last run22 h agoNo longer kept')
    expect(screen.getByRole('dialog')).not.toHaveTextContent('Never run')
  })

  it('is not said to be none when the runs cannot be read', async () => {
    const api = fakeApi()
    const { router } = await renderAt('/pipelines')
    await onSource('live')
    await screen.findByText('enrich_users')
    api.db.executions = []
    api.fail('GET', /^\/executions\/page$/, 502, { detail: 'The manager is unavailable' })
    await act(async () => router.navigate('/pipelines/enrich_users'))
    await waitFor(() => expect(section('Recent runs')).toHaveTextContent('The runs could not be read'))
    expect(screen.getByRole('dialog')).not.toHaveTextContent('Last run—Use Run')
    expect(screen.getByRole('dialog')).not.toHaveTextContent('Never run')
  })
})

describe('A pipeline with history on', () => {
  it('shows its slowest steps, jobs over time and top errors from the API', async () => {
    const api = fakeApi()
    const hour = Math.floor(Date.now() / 3_600_000) * 3_600_000
    const day = Math.floor(Date.now() / 86_400_000) * 86_400_000
    api.db.history = history({
      points: {
        jobs: [
          { at: new Date(day).toISOString(), value: 40 },
          { at: new Date(day - 2 * 86_400_000).toISOString(), value: 10 },
        ],
        failures: [{ at: new Date(day).toISOString(), value: 4 }],
      },
    })
    const { user } = await renderAt('/pipelines/orders_sync?tab=performance')
    await onSource('live')
    await waitFor(() => expect(section('Slowest steps')).toHaveTextContent('stamp'))
    const steps = within(section('Slowest steps')).getAllByRole('row').slice(1)
    expect(steps.map((r) => r.textContent)).toEqual(['stampper record · 12 attempts900 ms40 ms1s4', 'add_taxbatch · 12 attempts12 ms3 ms20 ms—'])
    // Seven days, a bar each: a day with no job is an empty bar, not a gap.
    expect(section('Job attempts per day')).toHaveTextContent('50 attempts · 4 failed')
    const bars = within(section('Job attempts per day')).getByRole('img').children
    expect(bars.length).toBeGreaterThanOrEqual(7)
    expect(within(section('Job attempts per day')).getByTitle(/: 40 attempts, 4 failed$/)).toBeInTheDocument()
    expect(section('Top errors')).toHaveTextContent('DestinationError')
    expect(section('Top errors')).toHaveTextContent('4 jobs')
    expect(api.sent('GET', /\/timeseries$/).at(-1)!.query).toMatchObject({ interval: '1d' })

    api.db.history.points = { jobs: [{ at: new Date(hour).toISOString(), value: 3 }] }
    await user.click(within(screen.getByRole('group', { name: 'Time range' })).getByRole('button', { name: '24 h' }))
    await waitFor(() => expect(section('Job attempts per hour')).toHaveTextContent('3 attempts · 0 failed'))
    expect(api.sent('GET', /\/timeseries$/).at(-1)!.query).toMatchObject({ interval: '1h' })
  })

  it('says when no job ran, and when the history does not answer', async () => {
    const api = fakeApi()
    api.db.history = history()
    await renderAt('/pipelines/enrich_users?tab=performance')
    await onSource('live')
    await screen.findByText('No job ran a step in this range.')
    expect(section('Job attempts per day')).toHaveTextContent('0 attempts · 0 failed')
  })

  it('says so when the history does not answer', async () => {
    const api = fakeApi()
    api.db.history = history()
    api.fail('GET', /\/steps$/, 503, { detail: 'ClickHouse did not answer' })
    await renderAt('/pipelines/orders_sync?tab=performance')
    await onSource('live')
    await screen.findByText('The history could not be read')
    expect(screen.getByText('ClickHouse did not answer')).toBeInTheDocument()
  })
})

describe('A run that waited before it began', () => {
  it('is as long in every place, and in the list stands where it was created', async () => {
    const api = fakeApi()
    const [created, began] = [ago(20), ago(10)]
    api.db.executions = [execution({ execution_id: 'e-waited', state: 'completed', created_at: created, started_at: began, completed_at: ago(9) })]
    await renderAt('/pipelines/orders_sync')
    await onSource('live')
    await waitFor(() => expect(screen.getByRole('dialog')).toHaveTextContent('A run takes1m 00s'))
    expect(screen.getByRole('dialog')).toHaveTextContent('Last run10 min ago')
    // The list of pipelines, behind the panel.
    expect(document.querySelector('main')).toHaveTextContent('10 min ago')

    cleanup()
    await renderAt('/executions?run=e-waited')
    await onSource('live')
    await waitFor(() => expect(screen.getByRole('dialog')).toHaveTextContent('Took1m 00s'))
    const row = document.querySelector('main .run-row')!
    expect(row).toHaveTextContent('1m 00s')
    // The time its order and its range filter go by.
    expect(row).toHaveTextContent(clock(`${created}Z`))
  })
})
