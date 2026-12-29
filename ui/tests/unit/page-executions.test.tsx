import { shortId } from '../../src/lib/format'
import { act, screen, waitFor, within } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { EXECUTIONS } from '../../src/api/mockData'
import { mockExecutionPage } from '../../src/api/demo'
import { EVERY_RUN } from '../../src/api/executionQuery'
import { execution, fakeApi, history, historyStatus, noApi } from './fakeApi'
import { filterBy, onSource, openFilter, renderAt, titled } from './render'

afterEach(() => vi.useRealTimers())

const table = () => screen.getByRole('table')
const bodyRows = () => within(table()).getAllByRole('row').slice(1)
// The mock's runs as the manager lists them: newest first, ties by id.
const newest = () => mockExecutionPage(EXECUTIONS, EVERY_RUN, 1000, Date.now())

describe('Executions on the mock', () => {
  it('lists the runs 15 to a page and pages on the last one shown', async () => {
    noApi()
    const { user, router } = await renderAt('/executions')
    await onSource('mock')
    await titled('Executions')
    const all = newest()
    await waitFor(() => expect(bodyRows()).toHaveLength(15))
    expect(screen.getByText(`1–15 of ${all.length} runs`)).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Previous page' })).toBeDisabled()

    await user.click(screen.getByRole('button', { name: 'Next page' }))
    expect(router.state.location.search).toBe(`?after=${all[14].execution_id}`)
    await waitFor(() => expect(bodyRows()).toHaveLength(all.length - 15))
    expect(screen.getByText(`16–${all.length} of ${all.length} runs`)).toBeInTheDocument()
    expect(screen.getByText('Page 2 of 2')).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Next page' })).toBeDisabled()
    await user.click(screen.getByRole('button', { name: 'Previous page' }))
    expect(router.state.location.search).toBe('')
    await waitFor(() => expect(bodyRows()).toHaveLength(15))
  })

  it('opened on a later page by a link, goes back to the newest page', async () => {
    noApi()
    const all = newest()
    const { user, router } = await renderAt(`/executions?after=${all[9].execution_id}`)
    await onSource('mock')
    await waitFor(() => expect(bodyRows()[0]).toHaveTextContent(all[10].pipeline_name))
    expect(screen.getByText(`${Math.min(15, all.length - 10)} of ${all.length} runs`)).toBeInTheDocument()
    expect(screen.queryByText(/^Page /)).toBeNull()
    await user.click(screen.getByRole('button', { name: 'Previous page' }))
    expect(router.state.location.search).toBe('')
  })

  it('lists the runs of the moment a link names', async () => {
    noApi()
    const all = newest()
    const [until, from] = [Date.parse(all[2].created_at), Date.parse(all[4].created_at)]
    const { router, user } = await renderAt(`/executions?range=${from}-${until}`)
    await onSource('mock')
    await waitFor(() => expect(bodyRows()).toHaveLength(all.filter((e) => Date.parse(e.created_at) >= from && Date.parse(e.created_at) < until).length))
    await filterBy(user, 'Started', /^Any time/)
    expect(router.state.location.search).toBe('')
    await waitFor(() => expect(bodyRows()).toHaveLength(15))
  })

  it('filters by state, pipelines, what started it and ID, and clears them', async () => {
    noApi()
    const { user, router } = await renderAt('/executions')
    await onSource('mock')
    const failed = EXECUTIONS.filter((e) => e.state === 'failed')

    await filterBy(user, 'State', /Failed/)
    await waitFor(() => expect(bodyRows()).toHaveLength(failed.length))

    await filterBy(user, 'Pipeline', /customer_sync/)
    await waitFor(() => expect(bodyRows()).toHaveLength(failed.filter((e) => e.pipeline_name === 'customer_sync').length))
    expect(router.state.location.search).toBe('?state=failed&pipeline=customer_sync')
    const filters = screen.getByRole('group', { name: 'Filters' })
    expect(filters).toHaveTextContent('Pipeline: customer_sync')
    expect(filters).toHaveTextContent('State: Failed')

    await filterBy(user, 'Started by', /DLQ/)
    await screen.findByText('No executions match these filters')
    await user.click(screen.getByRole('button', { name: 'Clear Started by' }))
    await waitFor(() => expect(bodyRows().length).toBeGreaterThan(0))
    await user.click(screen.getByRole('button', { name: 'Clear all' }))
    expect(router.state.location.search).toBe('')

    const fifth = newest()[4]
    await user.type(within(await openFilter(user, 'Execution')).getByRole('textbox', { name: 'Execution ID' }), shortId(fifth.execution_id))
    await user.keyboard('{Escape}')
    await waitFor(() => expect(bodyRows()).toHaveLength(1))
    expect(bodyRows()[0]).toHaveTextContent(fifth.pipeline_name)

    await user.click(bodyRows()[0])
    expect(router.state.location.search).toBe(`?id=${shortId(fifth.execution_id)}&run=${fifth.execution_id}`)
  })

  it('finds pipelines by name or folder, selects all it found and counts the runs of each', async () => {
    noApi()
    const { user, router } = await renderAt('/executions')
    await onSource('mock')
    const menu = await openFilter(user, 'Pipeline')
    const box = within(menu).getByRole('textbox', { name: 'Search pipelines or folders' })
    const boxes = () => within(menu).queryAllByRole('checkbox')
    expect(boxes().length).toBeGreaterThan(3)
    expect(within(menu).queryByRole('button', { name: /^Select all/ })).toBeNull()
    await user.type(box, 'nothing like it')
    expect(menu).toHaveTextContent('No pipeline matches.')
    await user.clear(box)
    await user.type(box, 'ORDERS/')
    const found = boxes().length
    const runs = boxes().map((b) => Number(b.closest('label')!.lastElementChild!.textContent)).reduce((a, b) => a + b, 0)
    await user.click(within(menu).getByRole('button', { name: `Select all ${found} found` }))
    expect(new URLSearchParams(router.state.location.search).getAll('pipeline')).toHaveLength(found)
    await user.click(within(menu).getByRole('button', { name: 'Clear this filter' }))
    expect(router.state.location.search).toBe('')
    await user.click(within(menu).getByRole('button', { name: `Select all ${found} found` }))
    await user.keyboard('{Escape}')
    expect(screen.getByRole('group', { name: 'Filters' })).toHaveTextContent(new RegExp(`^${runs} runs`))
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

    const sort = (name: RegExp) => user.click(screen.getByRole('button', { name }))
    await sort(/^Sort by jobs, most first/)
    await waitFor(() => expect(bodyRows()[0]).toHaveTextContent(`${Math.max(...active.map((e) => e.total_jobs)).toLocaleString('en-GB')} jobs`))
    expect(screen.getByText('Sorted by jobs, most first, over all pages')).toBeInTheDocument()
    await sort(/^Sort by jobs, fewest first/)
    // The one with none yet: still being planned, not empty.
    await waitFor(() => expect(bodyRows()[0]).toHaveTextContent('Planning jobs…'))
    await sort(/^Sort by time taken, longest first/)
    expect(screen.getByRole('columnheader', { name: 'Took' })).toHaveAttribute('aria-sort', 'descending')
    await sort(/^Sort by pipeline/)
    expect(screen.getByRole('columnheader', { name: 'Pipeline' })).toHaveAttribute('aria-sort', 'ascending')
    await sort(/^Sort by start, newest first/)
    expect(screen.getByRole('columnheader', { name: 'Started' })).toHaveAttribute('aria-sort', 'descending')
  })

  it('limits the time range to what is kept', async () => {
    noApi()
    const { user } = await renderAt('/executions')
    await onSource('mock')
    await filterBy(user, 'Started', 'Last 6 hours')
    await waitFor(() => expect(bodyRows().length).toBeLessThan(EXECUTIONS.length))
    await filterBy(user, 'Started', /^Any time/)
    await waitFor(() => expect(screen.queryByRole('group', { name: 'Filters' })).toBeNull())
  })
})

describe('Executions live', () => {
  const minutesAgo = (m: number) => new Date(Date.now() - m * 60_000).toISOString().replace('Z', '')
  const idBox = () => screen.getByRole<HTMLInputElement>('textbox', { name: 'Execution ID' })

  it('keeps every letter typed in the filter, however late the page renders', async () => {
    noApi()
    const { user, router } = await renderAt('/executions')
    await onSource('mock')
    await openFilter(user, 'Execution')
    const box = idBox()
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
    expect(router.state.location.search).toBe('?id=orders')
    await act(() => router.navigate('/executions?id=invoice'))
    expect(idBox()).toHaveValue('invoice')
    await act(() => router.navigate(-1))
    expect(idBox()).toHaveValue('orders')
  })

  it('knows its page and the one before it after Back, also from another page', async () => {
    const api = fakeApi({ seed: false })
    for (let i = 0; i < 50; i++) api.db.executions.push(execution({ execution_id: `e-${String(i).padStart(2, '0')}`, created_at: minutesAgo(i + 1) }))
    const { user, router } = await renderAt('/executions')
    await onSource('live')
    const next = () => user.click(screen.getByRole('button', { name: 'Next page' }))
    await screen.findByText('1–15 of 50 runs')
    await next()
    await screen.findByText('16–30 of 50 runs')
    await next()
    await screen.findByText('31–45 of 50 runs')

    await user.click(screen.getAllByRole('link', { name: /^Executions/ })[0])
    await screen.findByText('1–15 of 50 runs')
    await next()
    await screen.findByText('16–30 of 50 runs')
    await act(() => router.navigate(-1))
    await screen.findByText('31–45 of 50 runs')
    expect(screen.getByText('Page 3 of 4')).toBeInTheDocument()

    await act(() => router.navigate('/settings'))
    await act(() => router.navigate(-1))
    await screen.findByText('31–45 of 50 runs')
    await user.click(screen.getByRole('button', { name: 'Previous page' }))
    await screen.findByText('16–30 of 50 runs')
    expect(router.state.location.search).toBe('?after=e-14')
  })

  it('does not number a page reached from a link to a later one, and still goes back to it', async () => {
    const api = fakeApi({ seed: false })
    for (let i = 0; i < 40; i++) api.db.executions.push(execution({ execution_id: `e-${String(i).padStart(2, '0')}`, created_at: minutesAgo(i + 1) }))
    const { user, router } = await renderAt('/executions?after=e-04')
    await onSource('live')
    await screen.findByText('15 of 40 runs')
    await user.click(screen.getByRole('button', { name: 'Next page' }))
    await waitFor(() => expect(router.state.location.search).toBe('?after=e-19'))
    await screen.findByText('15 of 40 runs')
    expect(screen.queryByText(/^Page /)).toBeNull()
    await user.click(screen.getByRole('button', { name: 'Previous page' }))
    expect(router.state.location.search).toBe('?after=e-04')
  })

  it('tells the runs of one schedule apart, and finds one by the ID it shows', async () => {
    const api = fakeApi({ seed: false })
    for (const hex of ['1a2b3c4d', '5e6f7a8b']) api.db.executions.push(execution({ execution_id: `sched-every-hour-${hex}`, triggered_by: 'schedule' }))
    const { user } = await renderAt('/executions')
    await onSource('live')
    await waitFor(() => expect(bodyRows()).toHaveLength(2))
    expect(screen.getByText('1a2b3c4d')).toBeInTheDocument()
    await openFilter(user, 'Execution')
    await user.type(idBox(), '5e6f7a8b')
    await user.keyboard('{Escape}')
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
    await filterBy(user, 'Started by', /Chained by a hook/)
    await waitFor(() => expect(api.sent('GET', /^\/executions\/page$/).some((c) => c.query.triggered_by === 'run_pipeline')).toBe(true))
  })

  it('says that it is loading, not that there are no results, and counts one run as one', async () => {
    const api = fakeApi({ seed: false })
    for (let i = 0; i < 2; i++) api.db.executions.push(execution({ execution_id: `e-${i}`, created_at: minutesAgo(i + 1), total_jobs: 1, jobs_completed: 1 }))
    await renderAt('/executions?after=e-0')
    expect(await screen.findByText('Loading…')).toBeInTheDocument()
    expect(screen.queryByText('No results')).toBeNull()
    expect(await screen.findByText('1 of 2 runs')).toBeInTheDocument()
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
    expect(running).toHaveTextContent(/distributed.*Manual \/ API/)
    expect(failed).toHaveTextContent(/local.*Schedule|local/)
    expect(failed).toHaveTextContent('2 failed')
    // Records from before the rollup are not known: a dash, not 0.
    expect(within(old).getAllByText('—').length).toBeGreaterThan(0)
  })

  it('finds a pipeline whose name has capitals', async () => {
    const api = fakeApi()
    api.db.executions[2].pipeline_name = 'OrdersEU'
    const { user } = await renderAt('/executions')
    await onSource('live')
    const menu = await openFilter(user, 'Pipeline')
    await user.type(within(menu).getByRole('textbox', { name: 'Search pipelines or folders' }), 'orderse')
    // Its runs are listed, though no pipeline of the name is deployed.
    await user.click(await within(menu).findByRole('checkbox', { name: /OrdersEU.*not deployed/ }))
    await user.keyboard('{Escape}')
    await waitFor(() => expect(bodyRows()).toHaveLength(1))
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

    await filterBy(user, 'State', /Failed/)
    await filterBy(user, 'Started by', /Schedule/)
    await filterBy(user, 'Started', 'Last 24 hours')
    await waitFor(() => expect(bodyRows()[0]).toHaveTextContent('Schedule'))
    const asked = api.sent('GET', /^\/executions\/page$/).filter((c) => c.query.limit === '15').at(-1)!.query
    expect(asked).toMatchObject({ state: 'failed', triggered_by: 'schedule', limit: '15' })
    expect(Date.now() - Date.parse(asked.since)).toBeGreaterThanOrEqual(24 * 3600_000 - 60_000)
    expect(bodyRows()).toHaveLength(15)
    expect(await screen.findByText('1–15 of 20 runs')).toBeInTheDocument()

    await user.click(screen.getByRole('button', { name: 'Next page' }))
    expect(router.state.location.search).toContain('after=e-sched-14')
    await waitFor(() => expect(bodyRows()).toHaveLength(5))
    // The last page asked for, not the poll of the newest runs.
    expect(api.sent('GET', /^\/executions\/page$/).filter((c) => c.query.limit === '15').at(-1)!.query.cursor).toBe('e-sched-14')
    expect(screen.getByText('16–20 of 20 runs')).toBeInTheDocument()

    await user.click(screen.getByRole('button', { name: 'Clear Started by' }))
    expect(router.state.location.search).not.toContain('after=')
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
    api.fail('GET', /^\/executions\/page$/, 422, { detail: 'before: no execution e-gone' })
    await renderAt('/executions?after=e-gone')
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
    const times = await openFilter(user, 'Started')
    expect(within(times).getByRole('button', { name: 'Any time (30 days kept)' })).toHaveAttribute('aria-pressed', 'true')
    expect(within(times).getByRole('button', { name: 'Last 7 days' })).toBeEnabled()
    await user.keyboard('{Escape}')
    // A run three days old, with the job counts its row keeps.
    expect(bodyRows()[3]).toHaveTextContent('3 failed')

    await user.click(screen.getByRole('button', { name: 'Next page' }))
    expect(router.state.location.search).toContain('after=at-15')
    await waitFor(() => expect(bodyRows()).toHaveLength(8))
    expect(api.sent('GET', /^\/analytics\/executions$/).at(-1)!.query.cursor).toBe('at-15')
    expect(screen.getByRole('button', { name: 'Next page' })).toBeDisabled()

    await filterBy(user, 'State', /Pending/, /Running/, /Paused/)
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
    await waitFor(() => expect(router.state.location.search).toContain('after=e-'))

    mend()
    store.reloadLive()
    await waitFor(() => expect(api.sent('GET', /^\/analytics\/executions$/).length).toBeGreaterThan(0))
    await waitFor(() => expect(router.state.location.search).not.toContain('after='))
    expect(api.sent('GET', /^\/analytics\/executions$/).every((c) => c.query.cursor === undefined)).toBe(true)
    await waitFor(() => expect(screen.getByText(/^Page 1/)).toBeInTheDocument())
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
    expect(router.state.location.search).toContain('after=e-')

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
    const times = await openFilter(user, 'Started')
    await within(times).findByRole('button', { name: 'Any time (10 days kept)' })
    expect(within(times).getByRole('button', { name: 'Last 7 days' })).toBeEnabled()
    expect(within(times).getByRole('button', { name: 'Last 30 days (10 days kept)' })).toBeDisabled()
  })
})
