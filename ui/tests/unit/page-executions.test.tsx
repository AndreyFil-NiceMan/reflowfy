import { act, screen, waitFor, within } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { EXECUTIONS } from '../../src/api/mockData'
import { mockExecutionPage } from '../../src/api/store'
import { execution, fakeApi, history, historyStatus, noApi } from './fakeApi'
import { onSource, pick, renderAt, titled } from './render'

afterEach(() => vi.useRealTimers())

const table = () => screen.getByRole('table')
const bodyRows = () => within(table()).getAllByRole('row').slice(1)
// The mock's runs as the manager lists them: newest first, ties by id.
const newest = () => mockExecutionPage(EXECUTIONS, { state: 'all', pipeline: '', trigger: '', hours: null, before: null }, 1000, Date.now())

describe('Executions on the mock', () => {
  it('lists the runs 15 to a page and pages on the last one shown', async () => {
    noApi()
    const { user, router } = await renderAt('/executions')
    await onSource('mock')
    await titled('Executions')
    const all = newest()
    await waitFor(() => expect(bodyRows()).toHaveLength(15))
    expect(screen.getByText('1–15')).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Previous page' })).toBeDisabled()

    await user.click(screen.getByRole('button', { name: 'Next page' }))
    expect(router.state.location.search).toBe(`?before=${all[14].execution_id}`)
    await waitFor(() => expect(bodyRows()).toHaveLength(all.length - 15))
    expect(screen.getByText(`16–${all.length} of ${all.length}`)).toBeInTheDocument()
    expect(screen.getByText('Page 2')).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Next page' })).toBeDisabled()
    await user.click(screen.getByRole('button', { name: 'Previous page' }))
    expect(router.state.location.search).toBe('')
    await waitFor(() => expect(bodyRows()).toHaveLength(15))
  })

  it('opened on a later page by a link, goes back to the newest page', async () => {
    noApi()
    const all = newest()
    const { user, router } = await renderAt(`/executions?before=${all[9].execution_id}`)
    await onSource('mock')
    await waitFor(() => expect(bodyRows()[0]).toHaveTextContent(all[10].pipeline_name))
    expect(screen.getByText(`${Math.min(15, all.length - 10)} older runs`)).toBeInTheDocument()
    expect(screen.queryByText(/^Page /)).toBeNull()
    await user.click(screen.getByRole('button', { name: 'Previous page' }))
    expect(router.state.location.search).toBe('')
  })

  it('filters by state, pipeline, start and text, and clears them', async () => {
    noApi()
    const { user, router } = await renderAt('/executions')
    await onSource('mock')
    const failed = EXECUTIONS.filter((e) => e.state === 'failed')

    await user.click(within(screen.getByRole('group', { name: 'State' })).getByRole('button', { name: /Failed/ }))
    await waitFor(() => expect(bodyRows()).toHaveLength(failed.length))

    await pick(user, screen.getByRole('combobox', { name: 'Pipeline' }), 'customer_sync')
    await waitFor(() => expect(bodyRows()).toHaveLength(failed.filter((e) => e.pipeline_name === 'customer_sync').length))
    expect(router.state.location.search).toBe('?state=failed&pipeline=customer_sync')

    await pick(user, screen.getByRole('combobox', { name: 'Started by' }), 'DLQ')
    await screen.findByText('No executions match these filters')
    expect(screen.getByText('customer_sync has no failed runs in this range.')).toBeInTheDocument()
    await user.click(screen.getAllByRole('button', { name: /Clear filters/ })[0])
    expect(router.state.location.search).toBe('')

    const fifth = newest()[4]
    await user.type(screen.getByRole('textbox', { name: 'Filter this page by execution ID or pipeline' }), fifth.execution_id.slice(0, 8))
    await waitFor(() => expect(bodyRows()).toHaveLength(1))
    expect(bodyRows()[0]).toHaveTextContent(fifth.pipeline_name)

    await user.click(bodyRows()[0])
    expect(router.state.location.search).toBe(`?q=${fifth.execution_id.slice(0, 8)}&run=${fifth.execution_id}`)
  })

  it('opens a run in a panel over the list, and closes it back to the same filters', async () => {
    noApi()
    const { user, router } = await renderAt('/executions?state=failed&pipeline=customer_sync')
    await onSource('mock')
    await waitFor(() => expect(bodyRows().length).toBeGreaterThan(0))
    await user.click(within(bodyRows()[0]).getByRole('link', { name: 'customer_sync' }))
    const panel = await screen.findByRole('dialog', { name: 'customer_sync' })
    await user.click(within(panel).getByRole('button', { name: /All errors/ }))
    expect(within(panel).getByRole('tab', { name: /Errors/ })).toHaveAttribute('aria-selected', 'true')
    await user.click(within(panel).getByRole('tab', { name: 'Overview' }))
    expect(within(panel).getByRole('link', { name: 'customer_sync' })).toHaveAttribute('href', '/pipelines/customer_sync')
    expect(panel).toHaveTextContent('tenant=')
    await user.click(within(panel).getByRole('button', { name: 'Close' }))
    await waitFor(() => expect(screen.queryByRole('dialog')).toBeNull())
    expect(router.state.location.search).toBe('?state=failed&pipeline=customer_sync')
  })

  it('says so when the run of a link is not there', async () => {
    noApi()
    await renderAt('/executions?run=no-such-run')
    await onSource('mock')
    expect(await screen.findByRole('dialog')).toHaveTextContent('No execution no-such-')
  })

  it('shows the reason of a run on one line, whole in its title', async () => {
    noApi()
    await renderAt('/executions?pipeline=orders_to_kafka')
    await onSource('mock')
    const reason = await screen.findByTitle('Replay December orders into the new topic')
    expect(reason).toHaveTextContent('Replay December orders into the new topic')
  })

  it('says when the text filter found nothing on the page shown', async () => {
    noApi()
    const { user } = await renderAt('/executions')
    await onSource('mock')
    await user.type(screen.getByRole('textbox', { name: 'Filter this page by execution ID or pipeline' }), 'zzzz')
    await screen.findByText('No execution on this page matches')
    expect(screen.getByText(/reads only the page shown/)).toBeInTheDocument()
  })

  it('says in the list that a run had no jobs, not "0 jobs"', async () => {
    noApi()
    await renderAt('/executions?state=completed&pipeline=invoice_export')
    await onSource('mock')
    await waitFor(() => expect(bodyRows()).toHaveLength(2))
    expect(bodyRows()[0]).toHaveTextContent('No jobs')
    expect(bodyRows()[1]).toHaveTextContent('81 jobs')
    expect(screen.queryByText(/\b0 jobs/)).not.toBeInTheDocument()
  })

  it('shows active runs and sorts by jobs and time taken', async () => {
    noApi()
    const { user } = await renderAt('/executions?state=active')
    await onSource('mock')
    const active = EXECUTIONS.filter((e) => ['running', 'paused', 'pending'].includes(e.state))
    await waitFor(() => expect(bodyRows()).toHaveLength(active.length))

    await user.click(screen.getByRole('button', { name: 'Sort by Jobs' }))
    expect(bodyRows()[0]).toHaveTextContent(`${Math.max(...active.map((e) => e.total_jobs)).toLocaleString('en-GB')} jobs`)
    await user.click(screen.getByRole('button', { name: 'Sort by Jobs' }))
    // The one with none yet: still being planned, not empty.
    expect(bodyRows()[0]).toHaveTextContent('Planning jobs…')
    await user.click(screen.getByRole('button', { name: 'Sort by Took' }))
    expect(screen.getByRole('columnheader', { name: /Took/ })).toHaveAttribute('aria-sort', 'descending')
    expect(screen.getByText('Sorted within this page; pages go newest first.')).toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: 'Sort by Started' }))
    expect(screen.getByRole('columnheader', { name: /Started/ })).toHaveAttribute('aria-sort', 'descending')
  })

  it('limits the time range to what is kept', async () => {
    noApi()
    const { user } = await renderAt('/executions')
    await onSource('mock')
    const range = screen.getByRole('combobox', { name: 'Time range' })
    await pick(user, range, 'Last 6 hours')
    await waitFor(() => expect(bodyRows().length).toBeLessThan(EXECUTIONS.length))
    await pick(user, range, /^Any time/)
  })
})

describe('Executions live', () => {
  const minutesAgo = (m: number) => new Date(Date.now() - m * 60_000).toISOString().replace('Z', '')
  const filterBox = () => screen.getByRole<HTMLInputElement>('textbox', { name: 'Filter this page by execution ID or pipeline' })

  it('keeps every letter typed in the filter, however late the page renders', async () => {
    noApi()
    const { router } = await renderAt('/executions')
    await onSource('mock')
    const box = filterBox()
    // As a browser does it: no `act`, which would render everything before the next key.
    const env = globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }
    const was = env.IS_REACT_ACT_ENVIRONMENT
    env.IS_REACT_ACT_ENVIRONMENT = false
    try {
      for (const letter of 'orders') {
        Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, 'value')!.set!.call(box, box.value + letter)
        box.dispatchEvent(new Event('input', { bubbles: true }))
      }
      expect(box.value).toBe('orders')
    } finally {
      env.IS_REACT_ACT_ENVIRONMENT = was
    }
    expect(router.state.location.search).toBe('?q=orders')
    await act(() => router.navigate('/executions?q=invoice'))
    expect(filterBox()).toHaveValue('invoice')
    await act(() => router.navigate(-1))
    expect(filterBox()).toHaveValue('orders')
  })

  it('knows its page and the one before it after Back, also from another page', async () => {
    const api = fakeApi({ seed: false })
    for (let i = 0; i < 50; i++) api.db.executions.push(execution({ execution_id: `e-${String(i).padStart(2, '0')}`, created_at: minutesAgo(i + 1) }))
    const { user, router } = await renderAt('/executions')
    await onSource('live')
    const next = () => user.click(screen.getByRole('button', { name: 'Next page' }))
    await screen.findByText('1–15')
    await next()
    await screen.findByText('16–30')
    await next()
    await screen.findByText('31–45')

    await user.click(screen.getAllByRole('link', { name: /^Executions/ })[0])
    await screen.findByText('1–15')
    await next()
    await screen.findByText('16–30')
    await act(() => router.navigate(-1))
    await screen.findByText('31–45')
    expect(screen.getByText('Page 3')).toBeInTheDocument()

    await act(() => router.navigate('/settings'))
    await act(() => router.navigate(-1))
    await screen.findByText('31–45')
    await user.click(screen.getByRole('button', { name: 'Previous page' }))
    await screen.findByText('16–30')
    expect(router.state.location.search).toBe('?before=e-14')
  })

  it('does not number a page reached from a link to a later one, and still goes back to it', async () => {
    const api = fakeApi({ seed: false })
    for (let i = 0; i < 40; i++) api.db.executions.push(execution({ execution_id: `e-${String(i).padStart(2, '0')}`, created_at: minutesAgo(i + 1) }))
    const { user, router } = await renderAt('/executions?before=e-04')
    await onSource('live')
    await screen.findByText('15 older runs')
    await user.click(screen.getByRole('button', { name: 'Next page' }))
    await waitFor(() => expect(router.state.location.search).toBe('?before=e-19'))
    await screen.findByText('15 older runs')
    expect(screen.queryByText(/^Page /)).toBeNull()
    await user.click(screen.getByRole('button', { name: 'Previous page' }))
    expect(router.state.location.search).toBe('?before=e-04')
  })

  it('tells the runs of one schedule apart, and finds one by the ID it shows', async () => {
    const api = fakeApi({ seed: false })
    for (const hex of ['1a2b3c4d', '5e6f7a8b']) api.db.executions.push(execution({ execution_id: `sched-every-hour-${hex}`, triggered_by: 'schedule' }))
    const { user } = await renderAt('/executions')
    await onSource('live')
    await waitFor(() => expect(bodyRows()).toHaveLength(2))
    expect(screen.getByText('1a2b3c4d')).toBeInTheDocument()
    await user.type(filterBox(), '5e6f7a8b')
    await waitFor(() => expect(bodyRows()).toHaveLength(1))
    expect(bodyRows()[0]).toHaveTextContent('5e6f7a8b')

    await user.click(screen.getByRole('button', { name: /^Search/ }))
    await user.type(await screen.findByRole('combobox', { name: /Search pipelines/ }), '1a2b3c4d')
    expect(await screen.findByRole('option', { name: /1a2b3c4d/ })).toBeInTheDocument()
  })

  it('filters the runs a hook chained', async () => {
    const api = fakeApi()
    const { user } = await renderAt('/executions')
    await onSource('live')
    await pick(user, screen.getByRole('combobox', { name: 'Started by' }), 'Chained by a hook')
    await waitFor(() => expect(api.sent('GET', /^\/executions$/).some((c) => c.query.triggered_by === 'run_pipeline')).toBe(true))
  })

  it('says that it is loading, not that there are no results, and counts one run as one', async () => {
    const api = fakeApi({ seed: false })
    for (let i = 0; i < 2; i++) api.db.executions.push(execution({ execution_id: `e-${i}`, created_at: minutesAgo(i + 1), total_jobs: 1, jobs_completed: 1 }))
    await renderAt('/executions?before=e-0')
    expect(await screen.findByText('Loading…')).toBeInTheDocument()
    expect(screen.queryByText('No results')).toBeNull()
    expect(await screen.findByText('1 older run')).toBeInTheDocument()
    expect(screen.getByText('1 job')).toBeInTheDocument()
  })

  it('opens a run of the API in the panel, with its errors', async () => {
    const api = fakeApi()
    const failed = api.db.executions.find((e) => e.state === 'failed')!
    await renderAt(`/executions?run=${failed.execution_id}`)
    await onSource('live')
    const panel = await screen.findByRole('dialog', { name: failed.pipeline_name })
    await waitFor(() => expect(within(panel).getByRole('heading', { name: 'Errors' }).closest('section')).toHaveTextContent('2 failed jobs'))
  })

  it('lists the API runs with how they ran and the records they moved', async () => {
    fakeApi()
    await renderAt('/executions')
    await onSource('live')
    await waitFor(() => expect(bodyRows()).toHaveLength(3))

    const [running, failed, old] = bodyRows()
    expect(running).toHaveTextContent('Manual / API · distributed')
    expect(failed).toHaveTextContent('· local')
    expect(failed).toHaveTextContent('2 failed')
    // Records from before the rollup are not known: a dash, not 0.
    expect(within(old).getAllByText('—').length).toBeGreaterThan(0)
    expect(within(old).queryByText(/Manual \/ API · /)).toBeNull()
  })

  it('finds a pipeline whose name has capitals', async () => {
    const api = fakeApi()
    api.db.executions[2].pipeline_name = 'OrdersEU'
    const { user } = await renderAt('/executions')
    await onSource('live')
    await user.type(screen.getByRole('textbox', { name: 'Filter this page by execution ID or pipeline' }), 'OrdersE')
    expect(await screen.findByText('OrdersEU', { selector: 'td *' })).toBeInTheDocument()
  })

  it('asks the manager for the filters and pages on its before= cursor', async () => {
    const api = fakeApi()
    const ago = (m: number) => new Date(Date.now() - m * 60_000).toISOString().replace('Z', '')
    for (let i = 0; i < 20; i++) {
      api.db.executions.push(execution({ execution_id: `e-sched-${String(i).padStart(2, '0')}`, state: 'failed', triggered_by: 'schedule', created_at: ago(100 + i) }))
    }
    const { user, router } = await renderAt('/executions')
    await onSource('live')
    await waitFor(() => expect(bodyRows()).toHaveLength(15))

    await user.click(within(screen.getByRole('group', { name: 'State' })).getByRole('button', { name: /Failed/ }))
    await pick(user, screen.getByRole('combobox', { name: 'Started by' }), 'Schedule')
    await pick(user, screen.getByRole('combobox', { name: 'Time range' }), 'Last 24 hours')
    await waitFor(() => expect(bodyRows()[0]).toHaveTextContent('Schedule'))
    const asked = api.sent('GET', /^\/executions$/).filter((c) => c.query.limit === '16').at(-1)!.query
    expect(asked).toMatchObject({ state: 'failed', triggered_by: 'schedule', limit: '16' })
    expect(Date.now() - Date.parse(asked.since)).toBeGreaterThanOrEqual(24 * 3600_000 - 60_000)
    expect(bodyRows()).toHaveLength(15)
    expect(screen.getByText('1–15')).toBeInTheDocument()

    await user.click(screen.getByRole('button', { name: 'Next page' }))
    expect(router.state.location.search).toContain('before=e-sched-14')
    await waitFor(() => expect(bodyRows()).toHaveLength(5))
    // The last page asked for, not the poll of the newest runs.
    expect(api.sent('GET', /^\/executions$/).filter((c) => c.query.limit === '16').at(-1)!.query.before).toBe('e-sched-14')
    expect(screen.getByText('16–20 of 20')).toBeInTheDocument()

    await pick(user, screen.getByRole('combobox', { name: 'Started by' }), 'Any trigger')
    expect(router.state.location.search).not.toContain('before=')
  })

  it('lists the runs while the pipeline catalog has not answered', async () => {
    const api = fakeApi()
    api.fail('GET', /^\/pipelines$/, 502)
    await renderAt('/executions')
    await onSource('live')
    await waitFor(() => expect(bodyRows()).toHaveLength(3))
    expect(bodyRows()[0]).toHaveTextContent('orders_sync')
  })

  it('says so when the manager refuses the page', async () => {
    const api = fakeApi()
    api.fail('GET', /^\/executions$/, 422, { detail: 'before: no execution e-gone' })
    await renderAt('/executions?before=e-gone')
    await onSource('live')
    const title = await screen.findByText('The executions could not be read')
    // The page's own empty state says why (the poll banner may say it too).
    expect(title.closest('section')).toHaveTextContent(/before: no execution e-gone/)
  })
})

describe('Executions with history on', () => {
  it('reads the merged list, any range the history keeps, and pages on its cursor', async () => {
    const api = fakeApi()
    api.db.history = history()
    const ago = (m: number) => new Date(Date.now() - m * 60_000).toISOString().replace('Z', '')
    for (let i = 0; i < 20; i++) {
      api.db.executions.push(
        execution({ execution_id: `e-old-${String(i).padStart(2, '0')}`, state: 'failed', jobs_failed: 3, created_at: ago(3 * 24 * 60 + i), completed_at: ago(3 * 24 * 60 + i - 1) }),
      )
    }
    const { user, router } = await renderAt('/executions')
    await onSource('live')
    await waitFor(() => expect(api.sent('GET', /^\/analytics\/executions$/).length).toBeGreaterThan(0))
    await waitFor(() => expect(bodyRows()).toHaveLength(15))
    // "Any time" is as far back as the history answers for.
    const first = api.sent('GET', /^\/analytics\/executions$/).at(-1)!.query
    expect(first.limit).toBe('15')
    expect(Date.now() - Date.parse(first.from)).toBeGreaterThan(29.9 * 24 * 3600_000)
    const range = screen.getByRole('combobox', { name: 'Time range' })
    expect(range).toHaveTextContent('Any time (30 days kept)')
    await user.click(range)
    expect(await screen.findByRole('option', { name: 'Last 7 days' })).not.toHaveAttribute('aria-disabled', 'true')
    await user.keyboard('{Escape}')
    // A run three days old, with the job counts its row keeps.
    expect(bodyRows()[3]).toHaveTextContent('3 failed')

    await user.click(screen.getByRole('button', { name: 'Next page' }))
    expect(router.state.location.search).toContain('before=at-15')
    await waitFor(() => expect(bodyRows()).toHaveLength(8))
    expect(api.sent('GET', /^\/analytics\/executions$/).at(-1)!.query.cursor).toBe('at-15')
    expect(screen.getByRole('button', { name: 'Next page' })).toBeDisabled()

    await user.click(within(screen.getByRole('group', { name: 'State' })).getByRole('button', { name: /Active/ }))
    await waitFor(() => expect(bodyRows()).toHaveLength(1))
    expect(api.sent('GET', /^\/analytics\/executions$/).at(-1)!.query).toMatchObject({ state: 'pending,running,paused' })
  })

  it('starts from the newest page when the history comes on under a later one', async () => {
    // A cursor belongs to the list that made it: Postgres's is a run's id, which the merged
    // list refuses (422).
    const api = fakeApi()
    api.db.history = history()
    const ago = (m: number) => new Date(Date.now() - m * 60_000).toISOString().replace('Z', '')
    for (let i = 0; i < 20; i++) api.db.executions.push(execution({ execution_id: `e-${String(i).padStart(2, '0')}`, created_at: ago(i + 1) }))
    const mend = api.fail('GET', /^\/analytics\/status$/, 503)
    const { user, router, store } = await renderAt('/executions')
    await onSource('live')
    await waitFor(() => expect(bodyRows()).toHaveLength(15))
    expect(api.sent('GET', /^\/analytics\/executions$/)).toHaveLength(0)
    await user.click(screen.getByRole('button', { name: 'Next page' }))
    await waitFor(() => expect(router.state.location.search).toContain('before=e-'))

    mend()
    store.reloadLive()
    await waitFor(() => expect(api.sent('GET', /^\/analytics\/executions$/).length).toBeGreaterThan(0))
    await waitFor(() => expect(router.state.location.search).not.toContain('before'))
    expect(api.sent('GET', /^\/analytics\/executions$/).every((c) => c.query.cursor === undefined)).toBe(true)
    await waitFor(() => expect(screen.getByText('Page 1')).toBeInTheDocument())
  })

  it('lists the runs on a computer whose clock is behind the server', async () => {
    const api = fakeApi()
    api.db.history = history()
    api.ahead = 30 * 60_000
    // Begun 5 minutes ago, by the clock that wrote it.
    api.db.executions[0].created_at = new Date(Date.now() + 24.5 * 60_000).toISOString().replace('Z', '')
    await renderAt('/executions')
    await onSource('live')
    await waitFor(() => expect(bodyRows()).toHaveLength(3))
    expect(screen.queryByText('The executions could not be read')).toBeNull()
    expect(bodyRows()[0]).toHaveTextContent(/5m\s?\d+s?\s*so far/)
  })

  const AWAY = { detail: 'The history (ClickHouse) did not answer' }

  it('lists what Postgres has while ClickHouse does not answer, and all again once it does', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true })
    const api = fakeApi()
    api.db.history = history()
    for (let i = 0; i < 20; i++) api.db.executions.push(execution({ execution_id: `e-${String(i).padStart(2, '0')}` }))
    const mend = api.fail('GET', /^\/analytics\/executions$/, 503, AWAY)
    const { user, router } = await renderAt('/executions')
    await onSource('live')
    await waitFor(() => expect(bodyRows()).toHaveLength(15))
    expect(screen.getByRole('status')).toHaveTextContent('Only the runs Postgres still holds are listed: older ones are missing.')

    await user.click(screen.getByRole('button', { name: 'Next page' }))
    await waitFor(() => expect(bodyRows()).toHaveLength(8))
    expect(router.state.location.search).toContain('before=e-')

    mend()
    await act(async () => vi.advanceTimersByTimeAsync(16_000))
    await waitFor(() => expect(router.state.location.search).toBe(''))
    await waitFor(() => expect(bodyRows()).toHaveLength(15))
    expect(screen.queryByText(/Only the runs Postgres/)).toBeNull()
    // Neither list was asked for the page after a cursor of the other.
    expect(api.sent('GET', /^\/analytics\/executions$/).every((c) => c.query.cursor === undefined)).toBe(true)
  })

  it('asks a ClickHouse that did not answer with the query it failed on, not a lighter one', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true })
    const api = fakeApi()
    api.db.history = history()
    api.fail('GET', /^\/analytics\/executions$/, 503, AWAY)
    await renderAt('/executions?state=failed')
    await onSource('live')
    await screen.findByText(/Only the runs Postgres still holds/)
    await act(async () => vi.advanceTimersByTimeAsync(16_000))
    const asked = api.sent('GET', /^\/analytics\/executions$/).map((c) => [c.query.state, c.query.limit])
    expect(new Set(asked.map(String)).size).toBe(1)
    expect(asked[0][0]).toBe('failed')
    expect(asked.length).toBeLessThan(6)
  })

  it('keeps the page shown when reading it again fails, and says it is the last answer', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true })
    const api = fakeApi()
    api.db.history = history()
    await renderAt('/executions')
    await onSource('live')
    await waitFor(() => expect(bodyRows()).toHaveLength(3))
    const mend = api.fail('GET', /^\/analytics\/executions$/, 503, AWAY)
    await act(async () => vi.advanceTimersByTimeAsync(3_100))
    await screen.findByText('This is the last answer. The list could not be read again: The history (ClickHouse) did not answer')
    expect(bodyRows()).toHaveLength(3)
    mend()
    await act(async () => vi.advanceTimersByTimeAsync(3_100))
    await waitFor(() => expect(screen.queryByText(/This is the last answer/)).toBeNull())
    expect(bodyRows()).toHaveLength(3)
  })

  it('limits the ranges to the days kept', async () => {
    const api = fakeApi()
    api.db.history = history({ status: historyStatus({ max_range_days: 10 }) })
    const { user } = await renderAt('/executions')
    await onSource('live')
    const range = screen.getByRole('combobox', { name: 'Time range' })
    await waitFor(() => expect(range).toHaveTextContent('Any time (10 days kept)'))
    await user.click(range)
    expect(await screen.findByRole('option', { name: 'Last 7 days' })).not.toHaveAttribute('aria-disabled', 'true')
    expect(screen.getByRole('option', { name: 'Last 30 days (10 days kept)' })).toHaveAttribute('aria-disabled', 'true')
  })
})
