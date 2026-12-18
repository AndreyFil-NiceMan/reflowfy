import { act, screen, waitFor, within } from '@testing-library/react'
import { describe, expect, it } from 'vitest'
import { fakeApi, noApi } from './fakeApi'
import { onSource, renderAt, titled, toastSays } from './render'

const section = (name: string) => screen.getByRole('heading', { name, level: 2 }).closest('section')!
const dialog = () => screen.getByRole('dialog')

describe('A pipeline on the mock', () => {
  it('shows what a job does, its class, settings, history and recent runs', async () => {
    noApi()
    const { user } = await renderAt('/pipelines/orders_to_kafka')
    await onSource('mock')
    await titled('orders_to_kafka')
    expect(section('What a job does')).toHaveTextContent('elastic')
    expect(screen.getByLabelText('Source of orders_to_kafka')).toHaveTextContent('class OrdersToKafkaPipeline')
    expect(section('Settings')).toHaveTextContent('600 jobs/min')
    expect(section('Settings')).toHaveTextContent('On, by order_id')
    expect(section('Settings')).toHaveTextContent('2 retries')
    expect(section('Settings')).toHaveTextContent('on_execution_complete / _failed')
    expect(section('Parameters')).toHaveTextContent('active | inactive | all')
    expect(section('Recent runs')).toHaveTextContent(/runs? ·/)
    expect(section('Slowest steps')).toHaveTextContent('p95')
    expect(section('Jobs per day')).toHaveTextContent('jobs')

    await user.click(within(screen.getByRole('group', { name: 'Time range' })).getByRole('button', { name: '24 h' }))
    expect(screen.getByRole('heading', { name: 'Jobs per hour' })).toBeInTheDocument()
  })

  it('pauses a schedule with a reason, and goes back without pausing', async () => {
    noApi()
    const { user } = await renderAt('/pipelines/orders_to_kafka')
    await onSource('mock')
    await user.click(within(section('Schedules')).getByRole('button', { name: /Pause/ }))
    expect(dialog()).toHaveTextContent('Pause nightly?')
    await user.click(within(dialog()).getByRole('button', { name: 'Back' }))

    await user.click(within(section('Schedules')).getByRole('button', { name: /Pause/ }))
    await user.type(screen.getByLabelText(/Reason/), 'maintenance')
    await user.click(within(dialog()).getByRole('button', { name: /Pause schedule/ }))
    await toastSays('nightly paused. A manual run still works.')
    await waitFor(() => expect(section('Schedules')).toHaveTextContent('maintenance'))

    await user.click(within(section('Schedules')).getByRole('button', { name: /Resume/ }))
    await toastSays(/nightly resumed/)
  })

  it('shows a push pipeline with its records parameter and no schedules', async () => {
    noApi()
    await renderAt('/pipelines/order_enrichment')
    await onSource('mock')
    expect(section('Parameters')).toHaveTextContent('plus records, the pushed list')
    expect(section('Parameters')).toHaveTextContent('The pushed records, split into jobs of 100.')
    expect(section('Settings')).toHaveTextContent('PushPipeline, 100 records per job')
    expect(section('Settings')).toHaveTextContent('Off (duplicates allowed)')
    expect(section('Settings')).toHaveTextContent('Off: failed jobs stay failed')
    expect(section('Settings')).toHaveTextContent('None: unlimited')
    expect(section('Schedules')).toHaveTextContent('Runs only on demand.')
  })

  it('says when a pipeline takes no parameters', async () => {
    noApi()
    await renderAt('/pipelines/fx_rates_ingest')
    await onSource('mock')
    expect(section('Parameters')).toHaveTextContent('This pipeline takes no parameters.')
  })

  it('asks for the history level when it is off', async () => {
    noApi()
    const { store } = await renderAt('/pipelines/customer_sync')
    await onSource('mock')
    act(() => store.setLevel('live'))
    await waitFor(() => expect(section('History')).toHaveTextContent('Needs analytics (ClickHouse history)'))
    expect(section('Schedules')).toHaveTextContent('Paused')
  })

  it('says an unknown pipeline is not found', async () => {
    noApi()
    await renderAt('/pipelines/nope')
    await onSource('mock')
    await titled('Pipeline not found')
    expect(screen.getByText('No pipeline named nope')).toBeInTheDocument()
    expect(screen.getByRole('link', { name: 'All pipelines' })).toHaveAttribute('href', '/pipelines')
  })
})

describe('A pipeline on the API', () => {
  it('pauses and resumes its schedule through the API', async () => {
    const api = fakeApi()
    const { user } = await renderAt('/pipelines/orders_sync')
    await onSource('live')
    await titled('orders_sync')
    await waitFor(() => expect(section('Schedules')).toHaveTextContent('nightly'))
    expect(section('Schedules')).toHaveTextContent('Not yet')
    expect(section('Recent runs')).toHaveTextContent('2 runs')

    await user.click(within(section('Schedules')).getByRole('button', { name: /Pause/ }))
    await user.click(within(dialog()).getByRole('button', { name: /Pause schedule/ }))
    await toastSays('nightly paused. A manual run still works.')
    expect(api.sent('POST', /\/schedules\/orders_sync\/nightly\/pause$/)).toHaveLength(1)
    await waitFor(() => expect(section('Schedules')).toHaveTextContent('No reason given'))

    api.fail('POST', /\/resume$/, 404, { detail: 'No such schedule' })
    await user.click(within(section('Schedules')).getByRole('button', { name: /Resume/ }))
    await waitFor(() => expect(screen.getByRole('status')).toHaveTextContent(/No such schedule/))
  })

  it('reports a pause the API refused', async () => {
    const api = fakeApi()
    api.fail('POST', /\/pause$/, 502, {})
    const { user } = await renderAt('/pipelines/orders_sync')
    await onSource('live')
    await waitFor(() => expect(section('Schedules')).toHaveTextContent('nightly'))
    await user.click(within(section('Schedules')).getByRole('button', { name: /Pause/ }))
    await user.click(within(dialog()).getByRole('button', { name: /Pause schedule/ }))
    await waitFor(() => expect(screen.getByRole('status')).not.toBeEmptyDOMElement())
  })

  it('says a pipeline that never ran has no runs', async () => {
    const api = fakeApi()
    api.db.executions = []
    await renderAt('/pipelines/enrich_users')
    await onSource('live')
    await titled('enrich_users')
    expect(section('Recent runs')).toHaveTextContent('Never run here.')
    expect(section('Recent runs')).toHaveTextContent('0 runs')
  })

  it('shows the source, how each step runs and the destination the API describes', async () => {
    fakeApi()
    await renderAt('/pipelines/orders_sync')
    await onSource('live')
    await titled('orders_sync')
    const chain = section('What a job does')
    expect(chain).toHaveTextContent('SqlSource')
    expect(chain).toHaveTextContent('query=SELECT * FROM orders')
    expect(chain).toHaveTextContent('add_taxbatch')
    expect(chain).toHaveTextContent('stampper record')
    expect(chain).toHaveTextContent('KafkaDestination')
    expect(screen.getByText('on_execution_complete / _failed')).toBeInTheDocument()
  })
})
