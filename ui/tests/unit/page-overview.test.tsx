import { jobsBetween } from '../../src/api/history'
import { act, fireEvent, screen, waitFor, within } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { EXECUTIONS } from '../../src/api/mockData'
import { errorGroup, errorHistory, execution, fakeApi, history, noApi, pipelineHistory } from './fakeApi'
import { onSource, renderAt, titled } from './render'

const HOUR = 3_600_000
const panel = (name: string) => screen.getByRole('region', { name })
const timeline = () => panel('Timeline')
const jobs = () => panel('Jobs finished')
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
    const failing = (rows: Element[]) => rows.map((r) => r.querySelector('.rt-end .fail')!.textContent !== '')
    const folders = [...document.querySelectorAll('[data-folder]')]
    expect(folders.length).toBeGreaterThan(2)
    expect(failing(folders)[0]).toBe(true)
    expect(failing(folders)).toEqual(failing(folders).toSorted((a, b) => Number(b) - Number(a)))
    // A folder's pipelines follow it, in the same order.
    const [first] = folders
    const inside: Element[] = []
    for (let next = first.nextElementSibling; next?.matches('[data-pipeline]'); next = next.nextElementSibling) inside.push(next)
    expect(inside).toHaveLength(Number(first.querySelector('small')!.textContent))
    expect(failing(inside)[0]).toBe(true)
    expect(row('customer_sync').querySelector('.rt-end')).toHaveTextContent(/^\d+\d+(\.\d)?%$/)
    expect(timeline()).not.toHaveTextContent('Jobs finished')
    expect(jobs()).toHaveTextContent(/Finished[\d,]+Succeeded/)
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
    expect(within(side).getByRole('link', { name: 'See errors' })).toHaveAttribute('href', `/?run=${e.execution_id}&view=errors`)
    expect(router.state.location.pathname).toBe('/')

    await user.keyboard('{Escape}')
    expect(screen.queryByRole('complementary', { name: `Run of ${e.pipeline_name}` })).toBeNull()
    expect(bar).toHaveFocus()

    await user.click(bar)
    await user.click(button('Zoom to this run'))
    expect(button('Back to live')).toBeInTheDocument()
    await waitFor(() => expect(screen.getByRole('link', { name: 'Open run' })).toHaveAttribute('href', expect.stringContaining('from=')))
    await user.click(screen.getByRole('link', { name: 'Open run' }))
    expect(router.state.location.pathname).toBe('/')
    expect(router.state.location.search).toContain(`run=${e.execution_id}`)
    // It stays open, and the range it was opened from stays with it.
    await act(() => new Promise((done) => setTimeout(done, 500)))
    expect(router.state.location.search).toMatch(new RegExp(`^\\?from=\\d+&to=\\d+&run=${e.execution_id}$`))
    expect(screen.getByRole('tablist', { name: 'Execution details' })).toBeInTheDocument()
    // Back returns to that range.
    await act(async () => router.navigate(-1))
    expect(button('Back to live')).toBeInTheDocument()
    expect(button('Back to the previous range')).toBeEnabled()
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
    for (const state of [/^Completed/, /^No jobs/, /^Failed/, /^Running/, /^Scheduled/]) await user.click(within(timeline()).getByRole('button', { name: state }))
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
    expect(screen.queryByLabelText('From')).toBeNull()
    await waitFor(() => expect(router.state.location.search).toBe('?last=3600000'))

    await user.click(range())
    const time = (end: string, value: string) => fireEvent.change(screen.getByLabelText(end), { target: { value } })
    time('From', '12:00')
    time('To', '11:00')
    const day = (d: Date) => user.click(document.querySelector(`[data-day="${d.toLocaleDateString()}"]`)!)
    const yesterday = new Date(Date.now() - 24 * HOUR)
    // Two clicks on a day: that day, whole.
    await day(yesterday)
    await day(yesterday)
    expect(screen.getByLabelText('From')).toHaveValue('00:00')
    expect(screen.getByLabelText('To')).toHaveValue('23:59')
    time('From', '12:00')
    time('To', '11:00')
    await user.click(button('Apply'))
    expect(screen.getByRole('alert')).toHaveTextContent('“To” must be after “From”.')
    time('To', '14:30')
    await user.click(button('Apply'))
    expect(range()).toHaveTextContent(/12:00 to 14:30$/)
    expect(timeline()).toHaveTextContent('2.5 hours in view')

    await user.click(range())
    await user.keyboard('{Escape}')
    expect(screen.queryByLabelText('From')).toBeNull()
    expect(range()).toHaveFocus()
  })
})

describe('a range that cannot be shown as asked', () => {
  it('names the days it shows, not the older ones of the address', async () => {
    fakeApi()
    const from = Date.now() - 72 * HOUR
    await renderAt(`/?from=${from}&to=${from + 2 * HOUR}`)
    await onSource('live')
    const yesterday = new Date(Date.now() - 24 * HOUR)
    await waitFor(() => expect(range()).toHaveTextContent(`Yesterday ${String(yesterday.getHours()).padStart(2, '0')}:`))
    expect(jobs().querySelector('[data-slot=card-description]')).toHaveTextContent(/^yesterday/)
    expect(panel('Errors').querySelector('[data-slot=card-description]')).toHaveTextContent(/^yesterday/)
  })

  it('counts and reads what it shows once a minute, though the oldest day kept moves on', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true, now: new Date(2026, 11, 17, 12, 0, 2) })
    const api = fakeApi()
    api.db.day = { groups: [errorGroup({ error_type: 'KeyError', count: 3, pipelines: ['orders_sync'] })] }
    const from = Date.now() - 72 * HOUR
    await renderAt(`/?from=${from}&to=${from + 2 * HOUR}`)
    await onSource('live')
    await waitFor(() => expect(panel('Errors')).toHaveTextContent('KeyError'))
    const asked = () => api.sent('GET', /^\/stats\/(errors|timeline)$/).filter((c) => c.query.until || c.query.step).length
    const before = asked()
    await act(async () => vi.advanceTimersByTimeAsync(20_000))
    expect(asked()).toBe(before)
    expect(panel('Errors')).toHaveTextContent('KeyError')
    vi.useRealTimers()
  })

  it('says so when a time typed is later than anything it shows', async () => {
    vi.useFakeTimers({ toFake: ['Date'], now: new Date(2026, 11, 17, 12, 0) })
    fakeApi()
    const { user } = await renderAt('/')
    await onSource('live')
    await user.click(range())
    fireEvent.change(screen.getByLabelText('From'), { target: { value: '20:00' } })
    fireEvent.change(screen.getByLabelText('To'), { target: { value: '21:00' } })
    await user.click(button('Apply'))
    expect(screen.getByRole('alert')).toHaveTextContent('That is too far ahead. Scheduled runs are shown until Today 16:00.')
    expect(range()).toHaveTextContent('Last 6 hours')
    vi.useRealTimers()
  })

  it('shows the default range for times no clock can show', async () => {
    noApi()
    await renderAt('/?from=1e20&to=2e20')
    await onSource('mock')
    expect(range()).toHaveTextContent('Last 6 hours')
  })
})

describe('folders', () => {
  const folder = (name: string) => document.querySelector<HTMLElement>(`[data-folder="${name}"]`)!

  it('closes a folder to one line of when its pipelines ran, and remembers it', async () => {
    noApi()
    localStorage.clear()
    const { user, unmount } = await renderAt('/')
    await onSource('mock')
    expect(row('customer_sync')).toBeInTheDocument()
    expect(folder('crm').querySelector('.rt-strip')).toBeNull()
    await user.click(button(/^crm, \d pipelines$/))
    expect(button(/^crm, /)).toHaveAttribute('aria-expanded', 'false')
    expect(row('customer_sync')).toBeNull()
    expect(row('returns_backfill')).toBeInTheDocument()
    expect(folder('crm').querySelector('.rt-strip.rt-partial')).toBeInTheDocument()

    // What a filter finds shows in a closed folder too.
    await user.type(screen.getByRole('searchbox', { name: 'Filter pipelines' }), 'customer')
    expect(row('customer_sync')).toBeInTheDocument()
    unmount()

    const again = await renderAt('/')
    await onSource('mock')
    expect(row('customer_sync')).toBeNull()
    await again.user.click(button('Close all folders'))
    expect(document.querySelectorAll('[data-pipeline]')).toHaveLength(0)
    await again.user.click(button('Open all folders'))
    expect(row('customer_sync')).toBeInTheDocument()
    expect(localStorage.getItem('reflowfy.overview.closed-folders')).toBe('[]')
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
    const counts = (completed: number, failed: number, records_out: number) => ({ completed, failed, deduplicated: 0, records_out })
    api.db.timeline = {
      since: minute(360),
      until: minute(0),
      step_seconds: 60,
      total: counts(4990, 10, 70_000),
      before: counts(2400, 100, 9),
      buckets: [
        { at: minute(120), ...counts(4000, 0, 0) },
        { at: minute(30), ...counts(990, 10, 0) },
      ],
      pipelines: [{ pipeline: 'orders_sync', ...counts(990, 10, 70_000) }],
    }
    const { user } = await renderAt('/')
    await onSource('live')
    await waitFor(() => expect(jobs()).toHaveTextContent('Finished5,000100% more than the 6 hours before'))
    expect(jobs()).toHaveTextContent('Succeeded99.8%was 96%Failed10was 100Records out70k')
    expect(row('orders_sync').querySelector('.rt-end')).toHaveTextContent('1099%')
    expect(jobs().querySelectorAll('.jobs-bar')).toHaveLength(2)
    expect(api.sent('GET', /^\/stats\/timeline$/)[0].query).toMatchObject({ step: '60' })

    // The 24 hours before the last 24 are purged: nothing honest to compare with.
    await user.click(range())
    await user.click(button('Last 24 hours'))
    await waitFor(() => expect(api.sent('GET', /^\/stats\/timeline$/).at(-1)!.query.step).toBe('300'))
    // Both ranges have 5,000 jobs: the new answer is there once the old one's comparison is gone.
    await waitFor(() => expect(jobs()).not.toHaveTextContent('before'))
    expect(jobs()).toHaveTextContent('5,000')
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
    await waitFor(() => expect(jobs()).toHaveTextContent('20% more than the 6 hours before'))
    expect(jobs()).toHaveTextContent('100%was 50%Failed0was 5')
    // The 24 hours before the last 24 are purged: nothing honest to compare with.
    await user.click(range())
    await user.click(button('Last 24 hours'))
    expect(jobs()).not.toHaveTextContent('before')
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

  describe('come back to', () => {
    const state = (name: string) => within(timeline()).getByRole('button', { name: new RegExp(`^${name}`) })
    const run = (id: string, minutes: number, over = {}) =>
      execution({ execution_id: id, state: 'completed', created_at: ago(minutes), completed_at: ago(minutes - 0.5), jobs_completed: 1, total_jobs: 1, ...over })
    /** 450 runs that ended and two older ones still open, all read, and then another page. */
    async function left(opts?: Parameters<typeof fakeApi>[0]) {
      const api = fakeApi(opts)
      const open = { state: 'running', completed_at: null } as const
      api.db.executions = [...Array.from({ length: 450 }, (_, i) => run(`r${String(i).padStart(4, '0')}`, 10 + i / 2)), run('ends', 300, open), run('goes', 301, open)]
      // Neither the polls nor a run's own numbers: only the reads of the range tell of the old ones.
      vi.useFakeTimers({ toFake: ['setInterval', 'clearInterval'] })
      api.fail('GET', /\/stats$/, 502)
      const { router, user } = await renderAt('/')
      await onSource('live')
      await waitFor(() => expect(state('Completed')).toHaveTextContent('Completed 450'), { timeout: 3000 })
      expect(state('Running')).toHaveTextContent('Running 2')
      const read = () => api.sent('GET', /^\/executions$/).filter((c) => c.query.active_since)
      return { api, router, user, read, go: (to: string) => act(() => router.navigate(to)) }
    }

    afterEach(() => void vi.useRealTimers())

    it('reads what changed since, not every run again', async () => {
      const { api, read, go } = await left()
      expect(read()).toHaveLength(3)
      await go('/system')
      // One ends, one is purged, an old one is run again and one is new.
      const again = { state: 'failed', completed_at: ago(0), jobs_failed: 1, jobs_completed: 0 } as const
      api.db.executions = [run('new', 1), ...api.db.executions.flatMap((e) => (e.execution_id === 'goes' ? [] : e.execution_id === 'ends' ? [{ ...e, state: 'completed' as const, completed_at: ago(0) }] : e.execution_id === 'r0440' ? [{ ...e, ...again }] : [e]))]
      await go('/')
      expect(state('Completed')).toHaveTextContent(/Completed 45\d/)
      await waitFor(() => expect(state('Running')).toHaveTextContent('Running 0'), { timeout: 3000 })
      expect(state('Completed')).toHaveTextContent('Completed 451')
      expect(state('Failed')).toHaveTextContent('Failed 1')
      expect(read()).toHaveLength(4)
    })

    it('reads all of a longer range, which the last read did not reach', async () => {
      const { api, read, go } = await left()
      api.db.executions.push(run('older', 20 * 60))
      await go('/system')
      await go('/?last=86400000')
      await waitFor(() => expect(state('Completed')).toHaveTextContent('Completed 451'), { timeout: 3000 })
      expect(read()).toHaveLength(6)
    })

    it('reads all again after a while', async () => {
      const { read, go } = await left()
      await go('/system')
      vi.spyOn(Date, 'now').mockReturnValue(Date.now() + 11 * 60_000)
      await go('/')
      await waitFor(() => expect(read()).toHaveLength(6), { timeout: 3000 })
      vi.mocked(Date.now).mockRestore()
    })

    it.each(['/', '/system'])('knows no run any more after signing out on %s', async (from) => {
      sessionStorage.setItem('reflowfy.token', 's3cret')
      const { read, go, user, router } = await left({ token: 's3cret' })
      await go(from)
      await user.click(screen.getByRole('link', { name: 'Sign out' }))
      await waitFor(() => expect(router.state.location.pathname).toBe('/sign-in'))
      const { signIn } = await import('../../src/api/store')
      await act(() => signIn('s3cret'))
      await go('/')
      await waitFor(() => expect(read()).toHaveLength(6), { timeout: 3000 })
    })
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

  it('has no errors to read in a range that has not begun', async () => {
    const api = fakeApi()
    api.db.day = { groups: [errorGroup({ error_type: 'KeyError', count: 3, pipelines: ['orders_sync'] })] }
    await renderAt(`/?from=${Date.now() + HOUR}&to=${Date.now() + 2 * HOUR}`)
    await onSource('live')
    await waitFor(() => expect(panel('Errors')).toHaveTextContent('No job failed in this range.'))
    await act(() => new Promise((done) => setTimeout(done, 400)))
    expect(panel('Errors')).toHaveTextContent('No job failed in this range.')
    expect(api.sent('GET', /^\/stats\/errors$/).filter((c) => Date.parse(c.query.since) > Date.now())).toHaveLength(0)
  })
})

describe('the bars and numbers of a row', () => {
  const counts = (completed: number, failed: number) => ({ completed, failed, deduplicated: 0, records_out: 0 })
  const end = (pipeline: string) => row(pipeline).querySelector('.rt-end')

  it('are the server’s, none for a pipeline it does not name, and stay when rows are filtered', async () => {
    const api = fakeApi()
    const one = { state: 'completed' as const, created_at: ago(400), completed_at: ago(5), total_jobs: 10, jobs_completed: 10 }
    api.db.executions = [
      execution({ ...one, execution_id: 'a', pipeline_name: 'orders_sync' }),
      // Under way in the range, but none of its jobs finished there.
      execution({ ...one, execution_id: 'b', pipeline_name: 'enrich_users', state: 'failed', jobs_completed: 4, jobs_failed: 6 }),
    ]
    api.db.timeline = { since: ago(360), until: ago(0), step_seconds: 60, total: counts(97, 3), before: counts(0, 0), buckets: [], pipelines: [{ pipeline: 'orders_sync', ...counts(97, 3) }] }
    const { user } = await renderAt('/')
    await onSource('live')
    await waitFor(() => expect(end('orders_sync')).toHaveTextContent(/^397%$/))
    expect(end('enrich_users')).toHaveTextContent(/^—$/)
    await user.type(screen.getByRole('searchbox', { name: 'Filter pipelines' }), 'orders')
    expect(end('orders_sync')).toHaveTextContent(/^397%$/)
    await user.click(within(timeline()).getByRole('button', { name: /^Cancelled/ }))
    expect(end('orders_sync')).toHaveTextContent(/^397%$/)
  })

  it('draw a retried run once for each time it ran', async () => {
    const api = fakeApi()
    const idle_periods = [{ ended_at: ago(290), reopened_at: ago(20) }]
    api.db.executions = [execution({ execution_id: 'again', pipeline_name: 'orders_sync', state: 'running', created_at: ago(300), started_at: ago(300), completed_at: null, idle_periods, total_jobs: 100, jobs_completed: 40 })]
    await renderAt('/')
    await onSource('live')
    await waitFor(() => expect(row('orders_sync').querySelectorAll('[data-run="again"]')).toHaveLength(2))
    const [before, after] = row('orders_sync').querySelectorAll('[data-run="again"]')
    // How far it is, is said once: where it is.
    expect(before).toHaveTextContent('')
    expect(before).toHaveAccessibleName(/, 30m 0\ds, /)
    expect(after).toHaveAccessibleName(/, 30m 0\ds, /)
  })

  it('draw a block of runs that were all cancelled as cancelled', async () => {
    // Runs are put in one block by the clock's own minutes: these must not lie on both sides of one's edge.
    vi.useFakeTimers({ toFake: ['Date'], now: new Date(2026, 11, 17, 12, 3) })
    const api = fakeApi()
    const block = (pipeline_name: string, states: ('cancelled' | 'completed')[]) =>
      states.map((state, i) => execution({ execution_id: `${pipeline_name}-${i}`, pipeline_name, state, created_at: ago(60 + i / 50), completed_at: ago(60 + i / 50 - 0.01), total_jobs: 4, jobs_completed: 0 }))
    const twelve = Array<'cancelled'>(12).fill('cancelled')
    api.db.executions = [...block('orders_sync', twelve), ...block('enrich_users', [...twelve, 'completed'])]
    await renderAt('/')
    await onSource('live')
    const bar = (pipeline: string) => row(pipeline).querySelector('.rt-bar.is-many')
    await waitFor(() => expect(bar('orders_sync')).toHaveClass('rt-cancelled'))
    expect(bar('orders_sync')).toHaveAccessibleName(/, 0 failed, \d+ cancelled\. Zoom in on them$/)
    expect(bar('enrich_users')).toHaveClass('rt-completed')
    vi.useRealTimers()
  })
})

describe('Overview with history', () => {
  /** `n` runs, `every` minutes apart, the newest `first` minutes ago. */
  const runs = (n: number, first: number, every: number) =>
    Array.from({ length: n }, (_, i) => execution({ execution_id: `h${String(i).padStart(4, '0')}`, state: 'completed', created_at: ago(first + i * every), completed_at: ago(first + i * every - 0.5), jobs_completed: 1, total_jobs: 1 }))
  const completed = () => within(timeline()).getByRole('button', { name: /^Completed/ })

  it.each([
    ['within the day', 20],
    ['days after it began', 3 * 24 * 60],
  ])('has the end of a run that Postgres purged %s', async (_, began) => {
    const api = fakeApi()
    api.db.history = history()
    api.db.executions = [execution({ execution_id: 'brief', state: 'running', created_at: ago(began), completed_at: null })]
    await renderAt(`/?from=${Date.now() - 4 * 24 * HOUR}&to=${Date.now() + HOUR}`)
    await onSource('live')
    await waitFor(() => expect(within(timeline()).getByRole('button', { name: /^Running/ })).toHaveTextContent('Running 1'), { timeout: 3000 })
    api.db.executions = []
    api.db.purged = [execution({ execution_id: 'brief', state: 'completed', created_at: ago(began), completed_at: ago(0.1), jobs_completed: 1, total_jobs: 1 })]
    await waitFor(() => expect(completed()).toHaveTextContent('Completed 1'), { timeout: 8000 })
  }, 15_000)

  it('reads the older days again on the way forward through them', async () => {
    const api = fakeApi()
    api.db.history = history()
    api.db.executions = []
    api.db.purged = runs(20 * 24, 24 * 60, 60)
    const from = Date.now() - 15 * 24 * HOUR - HOUR / 2
    const { user } = await renderAt(`/?from=${from}&to=${from + 48 * HOUR}`)
    await onSource('live')
    await waitFor(() => expect(completed()).toHaveTextContent('Completed 48'), { timeout: 3000 })
    for (let i = 0; i < 2; i++) {
      await user.click(button('Move forward in time'))
      await waitFor(() => expect(completed()).toHaveTextContent('Completed 48'), { timeout: 3000 })
    }
    expect(timeline()).not.toHaveTextContent('zoom in for older ones')
  })

  it('says how far back it read a range with more runs than it reads', async () => {
    const api = fakeApi()
    api.db.history = history()
    api.db.executions = []
    api.db.purged = runs(2100, 24 * 60, 10)
    const { router } = await renderAt('/?last=2592000000')
    await onSource('live')
    await waitFor(() => expect(timeline()).toHaveTextContent('2,000 runs · 35 days in view · runs back to'), { timeout: 10_000 })
    // Come back to, it says so too, and reads only what is new.
    const read = () => api.sent('GET', /^\/analytics\/executions$/).filter((c) => c.query.active_since).length
    const before = read()
    await act(() => router.navigate('/system'))
    await act(() => router.navigate('/?last=2592000000'))
    await waitFor(() => expect(read()).toBe(before + 1), { timeout: 3000 })
    await waitFor(() => expect(timeline()).toHaveTextContent('2,000 runs · 35 days in view · runs back to'), { timeout: 3000 })
  })
})

describe('Overview counted by the history', () => {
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
    await waitFor(() => expect(jobs()).toHaveTextContent('Finished1,200same as the 7 days before'))
    expect(jobs()).toHaveTextContent('Succeeded97.5%was 97.5%Failed30')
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
