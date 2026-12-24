import { jobsBetween } from '../../src/api/history'
import { act, fireEvent, screen, waitFor, within } from '@testing-library/react'
import { describe, expect, it, vi } from 'vitest'
import { EXECUTIONS } from '../../src/api/mockData'
import { errorGroup, errorHistory, execution, fakeApi, history, noApi, pipelineHistory } from './fakeApi'
import { onSource, renderAt, titled } from './render'

const HOUR = 3_600_000
const panel = (name: string) => screen.getByRole('region', { name })
const timeline = () => panel('Timeline')
const plot = () => screen.getByRole('group', { name: /^Run timeline/ })
const range = () => document.querySelector('.range-button')!
const row = (pipeline: string) => document.querySelector<HTMLElement>(`[data-pipeline="${pipeline}"]`)!
const button = (name: string | RegExp) => screen.getByRole('button', { name })
const ago = (minutes: number) => new Date(Date.now() - minutes * 60_000).toISOString().replace('Z', '')

/** The plot has no layout here: its axis starts at 200 and is as wide as the page takes it to be. */
function laidOut() {
  plot().setPointerCapture = () => undefined
  document.querySelector('.rt-axis .rt-track')!.getBoundingClientRect = () => ({ left: 200, right: 1100, width: 900, top: 0, bottom: 32, height: 32, x: 200, y: 0, toJSON: () => null })
}

describe('Overview on the mock', () => {
  it('is the range, the timeline and the errors, and nothing the other pages show', async () => {
    noApi()
    await renderAt('/')
    await onSource('mock')
    await titled('Overview')
    expect(screen.getAllByRole('region').map((r) => r.querySelector('h2')?.textContent)).toEqual(expect.arrayContaining(['Timeline', 'Errors']))
    for (const gone of ['Now running', 'Next scheduled runs', 'Recently finished', 'Needs attention', 'Throughput', 'History']) expect(screen.queryByRole('region', { name: gone })).toBeNull()
    expect(screen.queryByRole('list', { name: 'Service health' })).toBeNull()
    expect(range()).toHaveTextContent('Last 6 hours')
    expect(button('Live')).toHaveAttribute('aria-pressed', 'true')
  })

  it('puts the pipelines that failed first, with their failures and success', async () => {
    noApi()
    await renderAt('/')
    await onSource('mock')
    const rows = [...document.querySelectorAll('[data-pipeline]')]
    const failed = rows.map((r) => r.querySelector('.rt-end .fail')!.textContent !== '')
    expect(failed[0]).toBe(true)
    expect(failed).toEqual(failed.toSorted((a, b) => Number(b) - Number(a)))
    expect(row('customer_sync').querySelector('.rt-end')).toHaveTextContent(/^\d+\d+(\.\d)?%$/)
    expect(timeline()).toHaveTextContent(/Jobs finished[\d,]+/)
  })

  it('opens a run beside the page, and Escape gives the bar its focus back', async () => {
    noApi()
    const { user, router } = await renderAt('/')
    await onSource('mock')
    const e = EXECUTIONS.find((x) => x.state === 'running' && x.jobs.failed > 0)!
    const bar = document.querySelector<HTMLElement>(`[data-run="${e.execution_id}"]`)!
    await user.click(bar)
    const side = screen.getByRole('complementary', { name: `Run of ${e.pipeline_name}` })
    expect(side).toHaveTextContent('Failed jobs')
    expect(side).toHaveTextContent('Done at about')
    expect(within(side).getByRole('link', { name: 'See errors' })).toHaveAttribute('href', `/executions/${e.execution_id}?tab=errors`)
    expect(router.state.location.pathname).toBe('/')

    await user.keyboard('{Escape}')
    expect(screen.queryByRole('complementary', { name: `Run of ${e.pipeline_name}` })).toBeNull()
    expect(bar).toHaveFocus()

    await user.click(bar)
    await user.click(button('Zoom to this run'))
    expect(button('Back to live')).toBeInTheDocument()
    await waitFor(() => expect(router.state.location.search).toContain('from='))
    await user.click(screen.getByRole('link', { name: 'Open run' }))
    expect(router.state.location.pathname).toBe(`/executions/${e.execution_id}`)
    // Back returns to the range it was opened from.
    await act(async () => router.navigate(-1))
    expect(button('Back to live')).toBeInTheDocument()
  })

  it('fades the pipelines an error did not hit', async () => {
    noApi()
    const { user } = await renderAt('/')
    await onSource('mock')
    await user.hover(within(panel('Errors')).getByText('PermanentDestinationError'))
    expect(row('customer_sync')).not.toHaveClass('is-dim')
    expect(row('fx_rates_ingest')).toHaveClass('is-dim')
    await user.unhover(panel('Errors').querySelector('.errors-wrap')!)
    expect(row('fx_rates_ingest')).not.toHaveClass('is-dim')
  })

  it('filters by name and by state', async () => {
    noApi()
    const { user } = await renderAt('/')
    await onSource('mock')
    await user.type(screen.getByRole('searchbox', { name: 'Filter pipelines' }), 'finance')
    expect([...document.querySelectorAll('[data-pipeline]')].map((r) => r.getAttribute('data-pipeline')).toSorted()).toEqual(['fx_rates_ingest', 'invoice_export'])
    for (const state of [/^Completed/, /^Failed/, /^Running/, /^Scheduled/]) await user.click(within(timeline()).getByRole('button', { name: state }))
    expect(timeline()).toHaveTextContent('No run in this range matches the filters.')
    await user.click(within(timeline()).getByRole('button', { name: /^Failed/ }))
    expect(row('fx_rates_ingest')).toBeInTheDocument()
  })
})

describe('moving through time', () => {
  it('zooms, moves, undoes and returns to live from the bar', async () => {
    noApi()
    const { user, router } = await renderAt('/')
    await onSource('mock')
    expect(button('Back to the previous range')).toBeDisabled()
    await user.click(button('Zoom in'))
    expect(timeline()).toHaveTextContent('3.5 hours in view')
    await user.click(button('Zoom out'))
    expect(timeline()).toHaveTextContent('7 hours in view')
    await user.click(button('Move back in time'))
    await waitFor(() => expect(router.state.location.search).toMatch(/^\?from=\d+&to=\d+$/))
    await user.click(button('Move forward in time'))
    await user.click(button('Back to the previous range'))
    await user.click(button('Back to the previous range'))
    await user.click(button('Back to the previous range'))
    expect(timeline()).toHaveTextContent('3.5 hours in view')
    await user.click(button('Back to live'))
    expect(range()).toHaveTextContent('Last 6 hours')
    await waitFor(() => expect(router.state.location.search).toBe(''))
  })

  it('answers the keys while the plot has the focus', async () => {
    noApi()
    const { user } = await renderAt('/')
    await onSource('mock')
    await user.type(screen.getByRole('searchbox', { name: 'Filter pipelines' }), '-+0')
    expect(range()).toHaveTextContent('Last 6 hours')
    act(() => plot().focus())
    await user.keyboard('+')
    expect(timeline()).toHaveTextContent('3.5 hours in view')
    await user.keyboard('-{ArrowLeft}{ArrowRight}')
    expect(timeline()).toHaveTextContent('7 hours in view')
    await user.keyboard('0')
    expect(button('Live')).toBeInTheDocument()
  })

  it('zooms to what is dragged across, and does not open the bar under it', async () => {
    noApi()
    await renderAt('/')
    await onSource('mock')
    laidOut()
    const bar = document.querySelector('[data-run]')!
    fireEvent.pointerDown(plot(), { button: 0, clientX: 300 })
    fireEvent.pointerMove(plot(), { clientX: 303 })
    expect(document.querySelector('.rt-brush')).toBeNull()
    fireEvent.pointerMove(plot(), { clientX: 400 })
    expect(document.querySelector<HTMLElement>('.rt-brush')!.style.width).toBe('100px')
    fireEvent.pointerUp(plot(), { clientX: 430 })
    fireEvent.click(bar)
    expect(document.querySelector('.run-panel')).toBeNull()
    // 130 of 900 pixels of seven hours.
    expect(timeline()).toHaveTextContent('1 hour in view')

    fireEvent.doubleClick(plot(), { clientX: 500 })
    expect(timeline()).toHaveTextContent('2 hours in view')
    fireEvent.pointerDown(plot(), { button: 0, clientX: 300 })
    fireEvent.pointerMove(plot(), { clientX: 500 })
    fireEvent.keyDown(plot(), { key: 'Escape' })
    fireEvent.pointerUp(plot(), { clientX: 500 })
    expect(timeline()).toHaveTextContent('2 hours in view')
  })

  it('zooms with Ctrl + scroll and moves with Shift + scroll, one step to undo', async () => {
    noApi()
    const { user } = await renderAt('/')
    await onSource('mock')
    laidOut()
    for (let i = 0; i < 5; i++) fireEvent.wheel(plot(), { deltaY: -60, ctrlKey: true, clientX: 600 })
    expect(timeline()).toHaveTextContent('2.1 hours in view')
    fireEvent.wheel(plot(), { deltaY: 100, shiftKey: true, clientX: 600 })
    expect(timeline()).toHaveTextContent('2.1 hours in view')
    // A plain scroll is the page's.
    expect(fireEvent.wheel(plot(), { deltaY: 100, clientX: 600 })).toBe(true)
    await user.click(button('Back to the previous range'))
    expect(range()).toHaveTextContent('Last 6 hours')
  })

  it('takes a quick range or an exact one', async () => {
    noApi()
    const { user, router } = await renderAt('/')
    await onSource('mock')
    await user.click(range())
    await user.click(button('Last hour'))
    expect(range()).toHaveTextContent('Last hour')
    expect(screen.queryByText('Exact range')).toBeNull()
    await waitFor(() => expect(router.state.location.search).toBe('?last=3600000'))

    await user.click(range())
    const from = screen.getByLabelText('From')
    const to = screen.getByLabelText('To')
    fireEvent.change(from, { target: { value: '2020-01-02T00:00' } })
    fireEvent.change(to, { target: { value: '2020-01-01T00:00' } })
    await user.click(button('Apply'))
    expect(screen.getByRole('alert')).toHaveTextContent('“To” must be after “From”.')
    fireEvent.change(from, { target: { value: '2019-01-01T00:00' } })
    await user.click(button('Apply'))
    expect(screen.getByRole('alert')).toHaveTextContent('That is too long ago.')
    await user.keyboard('{Escape}')
    expect(screen.queryByText('Exact range')).toBeNull()
    expect(range()).toHaveFocus()
  })
})

describe('Overview live', () => {
  it('shows the last day only where no history is kept', async () => {
    const api = fakeApi()
    api.db.day = { groups: [errorGroup({ error_type: 'KeyError', count: 3, pipelines: ['orders_sync'] })] }
    const { user } = await renderAt('/')
    await onSource('live')
    await waitFor(() => expect(row('orders_sync')).toBeInTheDocument())
    await waitFor(() => expect(panel('Errors')).toHaveTextContent('KeyError'))
    await user.click(range())
    expect(button('Last 24 hours')).toBeEnabled()
    expect(button('Last 7 days')).toBeDisabled()
    expect(button('Last 7 days')).toHaveAttribute('title', expect.stringContaining('needs ClickHouse history'))
    expect(api.sent('GET', /^\/analytics\/(overview|executions)$/)).toHaveLength(0)
  })

  it('counts the jobs as the manager does: all of them, by pipeline and against the period before', async () => {
    const api = fakeApi()
    const minute = (n: number) => new Date(Date.now() - n * 60_000).toISOString().slice(0, 19)
    const jobs = (completed: number, failed: number, records_out: number) => ({ completed, failed, deduplicated: 0, records_out })
    api.db.timeline = {
      since: minute(360),
      until: minute(0),
      step_seconds: 60,
      total: jobs(4990, 10, 70_000),
      before: jobs(2400, 100, 9),
      buckets: [
        { at: minute(120), ...jobs(4000, 0, 0) },
        { at: minute(30), ...jobs(990, 10, 0) },
      ],
      pipelines: [{ pipeline: 'orders_sync', ...jobs(990, 10, 70_000) }],
    }
    const { user } = await renderAt('/')
    await onSource('live')
    await waitFor(() => expect(timeline()).toHaveTextContent('Jobs finished5,00070k records out100% more than the 6 hours before'))
    expect(timeline()).toHaveTextContent('99.8%10 failedwas 96%')
    expect(row('orders_sync').querySelector('.rt-end')).toHaveTextContent('1099%')
    expect(timeline().querySelectorAll('.rt-bucket')).toHaveLength(2)
    expect(api.sent('GET', /^\/stats\/timeline$/)[0].query).toMatchObject({ step: '60' })

    // The 24 hours before the last 24 are purged: nothing honest to compare with.
    await user.click(range())
    await user.click(button('Last 24 hours'))
    await waitFor(() => expect(api.sent('GET', /^\/stats\/timeline$/).at(-1)!.query.step).toBe('300'))
    await waitFor(() => expect(timeline()).toHaveTextContent('5,000'))
    expect(timeline()).not.toHaveTextContent('before')
  })

  it('asks once where a zoom with the wheel stops, for the runs and jobs under way there', async () => {
    const api = fakeApi()
    api.db.day = { groups: [errorGroup({ error_type: 'KeyError', count: 3, pipelines: ['orders_sync'], over_time: [0, 2, 1] })] }
    await renderAt('/')
    await onSource('live')
    await waitFor(() => expect(panel('Errors').querySelectorAll('.error-when-bars i')).toHaveLength(3))
    const asked = () => api.sent('GET', /^\/stats\/(errors|timeline)$/).length
    const before = asked()
    for (let i = 0; i < 6; i++) fireEvent.click(button('Zoom in'))
    expect(asked()).toBe(before)
    await waitFor(() => expect(asked()).toBe(before + 2))
  })

  it('compares with as long before by the runs it has, where the manager cannot count them', async () => {
    const api = fakeApi()
    api.db.executions = [
      execution({ execution_id: 'a', state: 'completed', created_at: ago(60), completed_at: ago(50), jobs_completed: 12, total_jobs: 12 }),
      execution({ execution_id: 'b', state: 'failed', created_at: ago(500), completed_at: ago(490), jobs_completed: 5, jobs_failed: 5, total_jobs: 10 }),
    ]
    const { user } = await renderAt('/')
    await onSource('live')
    await waitFor(() => expect(timeline()).toHaveTextContent('20% more than the 6 hours before'))
    expect(timeline()).toHaveTextContent('100%0 failedwas 50%')
    // The 24 hours before the last 24 are purged: nothing honest to compare with.
    await user.click(range())
    await user.click(button('Last 24 hours'))
    expect(timeline()).not.toHaveTextContent('before')
  })

  it('reads every page of a busy window, and what it moves back to', async () => {
    const api = fakeApi()
    api.db.executions = Array.from({ length: 450 }, (_, i) =>
      execution({ execution_id: `r${String(i).padStart(4, '0')}`, state: 'completed', created_at: ago(10 + i), completed_at: ago(9.5 + i), jobs_completed: 1, total_jobs: 1 }),
    )
    const { user } = await renderAt('/')
    await onSource('live')
    await waitFor(() => expect(within(timeline()).getByRole('button', { name: /^Completed/ })).toHaveTextContent('Completed 351'), { timeout: 3000 })
    expect(api.sent('GET', /^\/executions$/).filter((c) => c.query.before)).not.toHaveLength(0)
    await user.click(button('Move back in time'))
    await waitFor(() => expect(within(timeline()).getByRole('button', { name: /^Completed/ })).toHaveTextContent('Completed 310'), { timeout: 3000 })
  })

  it('says when the older runs cannot be read, and tries again', async () => {
    const api = fakeApi()
    const { user } = await renderAt('/')
    await onSource('live')
    await waitFor(() => expect(row('orders_sync')).toBeInTheDocument())
    const heal = api.fail('GET', /^\/executions$/, 502, { error: 'Executions are unavailable' })
    vi.useFakeTimers({ shouldAdvanceTime: true })
    fireEvent.click(range())
    fireEvent.click(button('Last 24 hours'))
    await act(async () => vi.advanceTimersByTimeAsync(400))
    await waitFor(() => expect(timeline()).toHaveTextContent('older runs could not be read: Executions are unavailable'))
    heal()
    await act(async () => vi.advanceTimersByTimeAsync(10_500))
    await waitFor(() => expect(timeline()).not.toHaveTextContent('older runs could not be read'))
    vi.useRealTimers()
    void user
  })

  it('says when no job failed, and when the errors cannot be read', async () => {
    const api = fakeApi()
    api.db.day = { groups: [] }
    await renderAt('/')
    await onSource('live')
    await waitFor(() => expect(panel('Errors')).toHaveTextContent('No job failed in this range.'))
    api.fail('GET', /^\/stats\/errors$/, 502, { error: 'The manager is unavailable' })
    fireEvent.click(range())
    fireEvent.click(button('Last hour'))
    await waitFor(() => expect(panel('Errors')).toHaveTextContent('The manager is unavailable'))
  })
})

describe('Overview with history', () => {
  it('counts a long range in ClickHouse: every job, by pipeline and against the range before', async () => {
    const api = fakeApi()
    const base = history().overview
    const hour = (n: number) => new Date(Math.floor(Date.now() / HOUR) * HOUR - n * HOUR).toISOString()
    api.db.history = history({
      overview: {
        ...base,
        jobs: 1200,
        jobs_by_outcome: { completed: 1170, failed: 30 },
        failures: 30,
        success_rate: 0.975,
        records_out: 45_000,
        top_failing: [{ pipeline: 'orders_sync', failures: 30 }],
        hourly: [{ hour: hour(50), jobs: { completed: 1170, failed: 30, cancelled: 200 }, records_out: 45_000 }],
      },
      pipelines: [pipelineHistory('orders_sync', { jobs: 1000, failures: 30 }), pipelineHistory('enrich_users', { jobs: 200 })],
      errors: { orders_sync: [errorHistory({ error_type: 'SourceError', failed_jobs: 30 })] },
    })
    const { user } = await renderAt('/?last=604800000')
    await onSource('live')
    await waitFor(() => expect(timeline()).toHaveTextContent('Jobs finished1,20045k records outsame as the 7 days before'))
    expect(timeline()).toHaveTextContent('97.5%30 failed attemptswas 97.5%')
    expect(row('orders_sync').querySelector('.rt-end')).toHaveTextContent('3097%')
    expect(row('enrich_users').querySelector('.rt-end')).toHaveTextContent('100%')
    await waitFor(() => expect(panel('Errors')).toHaveTextContent('SourceError'))
    const [first, before] = api.sent('GET', /^\/analytics\/overview$/)
    expect(Math.round((Date.parse(first.query.to) - Date.parse(first.query.from)) / HOUR)).toBe(168)
    expect(before.query.to).toBe(first.query.from)

    // Of one pipeline, the runs in hand are what can be counted.
    await user.type(screen.getByRole('searchbox', { name: 'Filter pipelines' }), 'orders')
    expect(timeline()).not.toHaveTextContent('1,200')
  })
})

describe('the history\'s hours', () => {
  it('leave out the cancelled jobs, as the total does', async () => {
    const api = fakeApi()
    const hour = '2026-12-01T10:00:00Z'
    const day = history({}).overview
    api.db.history = history({ overview: { ...day, jobs: 12, jobs_by_outcome: { completed: 10, failed: 2, cancelled: 500 }, hourly: [{ hour, jobs: { completed: 10, failed: 2, cancelled: 500 }, records_out: 0 }] } })
    const read = await jobsBetween({ from: hour, to: hour })
    expect(read.hours).toEqual([{ at: Date.parse(hour), done: 10, failed: 2 }])
    expect(read.total).toMatchObject({ done: 10, failed: 2 })
  })
})
