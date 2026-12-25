import { act, fireEvent, screen, waitFor, within } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { DLQ, EXECUTIONS, PIPELINES, SCHEDULES } from '../../src/api/mockData'
import { fakeApi, noApi } from './fakeApi'
import { onSource, renderAt, titled } from './render'

const rail = () => screen.getByRole('complementary', { name: 'Main' })
const palette = () => screen.queryByRole('combobox', { name: 'Search pipelines, executions and pages' })
const options = () => within(screen.getByRole('listbox', { name: 'Results' })).queryAllByRole('option')

afterEach(() => vi.useRealTimers())

describe('the shell on the mock', () => {
  it('counts active runs, paused schedules, due DLQ jobs and recent failures', async () => {
    noApi()
    await renderAt('/')
    await onSource('mock')
    const active = EXECUTIONS.filter((e) => e.state === 'running' || e.state === 'pending').length
    expect(within(rail()).getByLabelText(`${active} active`)).toHaveTextContent(String(active))
    const paused = SCHEDULES.filter((s) => s.paused).length
    expect(within(rail()).getByLabelText(`${paused} paused`)).toBeInTheDocument()
    const due = DLQ.filter((d) => Date.parse(d.scheduled_for) <= Date.now()).length
    if (due > 0) expect(within(rail()).getByLabelText(`${due} due`)).toBeInTheDocument()
    expect(rail()).toHaveTextContent('Mock data.')
    expect(rail()).toHaveTextContent('reflowfy 1.1.14 (mock)')
    expect(within(rail()).queryByLabelText(/^Local time/)).not.toBeInTheDocument()
    const failing = EXECUTIONS.filter((e) => e.state === 'failed' && Date.parse(e.created_at) > Date.now() - 6 * 3600_000).length
    if (failing > 0) expect(within(rail()).getByRole('link', { name: /failed in the last 6 h/ })).toHaveAttribute('href', '/executions?state=failed&range=6h')
  })

  it('navigates from the rail', async () => {
    noApi()
    const { user, router } = await renderAt('/')
    await onSource('mock')
    await user.click(within(rail()).getByRole('link', { name: 'Pipelines' }))
    expect(router.state.location.pathname).toBe('/pipelines')
    await user.click(within(rail()).getByRole('link', { name: 'Reflowfy overview' }))
    expect(router.state.location.pathname).toBe('/')
  })

  it('has no run button in the top bar, and signs out', async () => {
    noApi()
    const { user, router } = await renderAt('/')
    await onSource('mock')
    expect(screen.queryByRole('link', { name: 'Run pipeline' })).toBeNull()
    sessionStorage.setItem('reflowfy.token', 't')
    await user.click(within(rail()).getByRole('link', { name: /Sign out/ }))
    expect(router.state.location.pathname).toBe('/sign-in')
    expect(sessionStorage.getItem('reflowfy.token')).toBeNull()
  })

  it('says a page that does not exist', async () => {
    noApi()
    const { user, router } = await renderAt('/no/such/page')
    await titled('Not found')
    await user.click(screen.getByRole('link', { name: 'Go to the overview' }))
    expect(router.state.location.pathname).toBe('/')
  })
})

describe('the command palette', () => {
  it('opens with Ctrl-K, Cmd-K and /, toggles, and ignores / while typing', async () => {
    noApi()
    await renderAt('/')
    await onSource('mock')
    expect(palette()).not.toBeInTheDocument()
    fireEvent.keyDown(window, { key: 'k', ctrlKey: true })
    expect(palette()).toBeInTheDocument()
    fireEvent.keyDown(window, { key: 'K', metaKey: true })
    await waitFor(() => expect(palette()).not.toBeInTheDocument())

    fireEvent.keyDown(window, { key: '/' })
    expect(palette()).toBeInTheDocument()
    fireEvent.keyDown(palette()!, { key: 'Escape' })
    await waitFor(() => expect(palette()).not.toBeInTheDocument())

    const input = document.createElement('input')
    document.body.appendChild(input)
    fireEvent.keyDown(input, { key: '/' })
    expect(palette()).not.toBeInTheDocument()
    const area = document.createElement('textarea')
    document.body.appendChild(area)
    fireEvent.keyDown(area, { key: '/' })
    expect(palette()).not.toBeInTheDocument()
    fireEvent.keyDown(window, { key: 'x' })
    expect(palette()).not.toBeInTheDocument()
    input.remove()
    area.remove()
  })

  it('opens with the K key of a layout that is not Latin, and not with that of one that is', async () => {
    noApi()
    await renderAt('/')
    await onSource('mock')
    fireEvent.keyDown(window, { key: 'e', code: 'KeyK', ctrlKey: true }) // Colemak's Ctrl-E
    expect(palette()).not.toBeInTheDocument()
    fireEvent.keyDown(window, { key: 'ל', code: 'KeyK', ctrlKey: true })
    expect(palette()).toBeInTheDocument()
  })

  it('lists the pages and recent runs, and moves with the arrow keys', async () => {
    noApi()
    const { user, router } = await renderAt('/')
    await onSource('mock')
    await user.click(screen.getByRole('button', { name: 'Search (Ctrl K)' }))
    expect(options()).toHaveLength(6 + 5)
    expect(options()[0]).toHaveAttribute('aria-selected', 'true')

    const input = palette()!
    fireEvent.keyDown(input, { key: 'ArrowUp' })
    expect(options()[0]).toHaveAttribute('aria-selected', 'true')
    fireEvent.keyDown(input, { key: 'ArrowDown' })
    fireEvent.keyDown(input, { key: 'ArrowDown' })
    expect(options()[2]).toHaveAttribute('aria-selected', 'true')
    expect(input).toHaveAttribute('aria-activedescendant', 'opt-2')
    for (let i = 0; i < 20; i++) fireEvent.keyDown(input, { key: 'ArrowDown' })
    expect(options()[10]).toHaveAttribute('aria-selected', 'true')
    fireEvent.keyDown(input, { key: 'Tab' })

    fireEvent.mouseEnter(options()[3])
    expect(options()[3]).toHaveAttribute('aria-selected', 'true')
    fireEvent.keyDown(input, { key: 'Enter' })
    expect(router.state.location.pathname).toBe('/schedules')
    expect(palette()).not.toBeInTheDocument()
  })

  it('finds a pipeline, its run page, and a run by its ID', async () => {
    noApi()
    const { user, router } = await renderAt('/')
    await onSource('mock')
    fireEvent.keyDown(window, { key: 'k', ctrlKey: true })
    const p = PIPELINES[0]
    await user.type(palette()!, p.name)
    expect(options().map((o) => o.textContent)).toEqual(expect.arrayContaining([expect.stringContaining(`Run ${p.name}`)]))
    await user.click(options().find((o) => o.textContent?.startsWith(`Run ${p.name}`))!)
    expect(router.state.location.pathname).toBe(`/pipelines/${p.name}/run`)

    fireEvent.keyDown(window, { key: 'k', ctrlKey: true })
    expect(palette()).toHaveValue('')
    const e = EXECUTIONS[7]
    await user.type(palette()!, e.execution_id.slice(0, 8))
    expect(options()[0]).toHaveTextContent(e.pipeline_name)
    fireEvent.keyDown(palette()!, { key: 'Enter' })
    expect(router.state.location.pathname).not.toMatch(/^\/executions\//)
    expect(router.state.location.search).toContain(`run=${e.execution_id}`)
  })

  it('says when nothing matches, and Enter then does nothing', async () => {
    noApi()
    const { user, router } = await renderAt('/')
    await onSource('mock')
    fireEvent.keyDown(window, { key: 'k', ctrlKey: true })
    await user.type(palette()!, 'zzzz-nothing')
    expect(options()).toHaveLength(0)
    expect(screen.getByRole('listbox')).toHaveTextContent('Nothing matches “zzzz-nothing”')
    fireEvent.keyDown(palette()!, { key: 'Enter' })
    expect(router.state.location.pathname).toBe('/')
    expect(palette()).toBeInTheDocument()
  })
})

describe('the shell on the API', () => {
  it('names the deployment and says when polling fails', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true })
    const api = fakeApi()
    await renderAt('/')
    await onSource('live')
    await waitFor(() => expect(rail()).toHaveTextContent('reflowfy-api 9.9.9'))
    expect(rail()).not.toHaveTextContent('Mock data.')

    api.fail('GET', /^\/executions$/, 502, { error: 'Executions are unavailable' })
    await act(async () => vi.advanceTimersByTimeAsync(3100))
    await waitFor(() => expect(rail()).toHaveTextContent('Not updating. Executions are unavailable. Showing the last answer.'))
  })
})

describe('before the first answer', () => {
  it('says it cannot reach Reflowfy instead of showing empty or invented pages', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true })
    const api = fakeApi()
    const heal = api.fail('GET', /^\/config$/, 503, { detail: 'starting' })
    await renderAt('/dlq')
    expect(rail()).toHaveTextContent('Connecting')
    expect(await screen.findByRole('alert')).toHaveTextContent('starting')
    expect(screen.queryByRole('heading', { name: 'DLQ' })).not.toBeInTheDocument()
    expect(rail()).not.toHaveTextContent('Mock data')

    heal()
    const manager = api.fail('GET', /^\/dlq\/jobs$/, 502, { error: 'The manager is unavailable' })
    await act(async () => vi.advanceTimersByTimeAsync(3100))
    await onSource('live')
    await waitFor(() => expect(screen.getByRole('alert')).toHaveTextContent('The manager is unavailable'))

    manager()
    await act(async () => vi.advanceTimersByTimeAsync(3100))
    expect(await screen.findByRole('heading', { name: 'DLQ' })).toBeInTheDocument()
  })

  it('lists no runs before it knows where to read them', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true })
    const api = fakeApi()
    const heal = api.fail('GET', /^\/config$/, 502, { error: 'The manager is unavailable' })
    await renderAt('/executions')
    expect(await screen.findByRole('alert')).toHaveTextContent('The manager is unavailable')
    expect(screen.queryByText('No executions match these filters')).not.toBeInTheDocument()

    heal()
    await act(async () => vi.advanceTimersByTimeAsync(3100))
    await onSource('live')
    expect(await screen.findByRole('heading', { name: 'Executions' })).toBeInTheDocument()
  })

  it('has a foot only while it has something to say', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true })
    const api = fakeApi()
    api.db.executions = []
    const { container } = await renderAt('/')
    await onSource('live')
    await waitFor(() => expect(screen.getByRole('heading', { name: 'Overview' })).toBeInTheDocument())
    expect(container.querySelector('.rail-foot')).toBeNull()

    const heal = api.fail('GET', /^\/dlq\/jobs$/, 502, { error: 'The manager is unavailable' })
    await act(async () => vi.advanceTimersByTimeAsync(20_000))
    await waitFor(() => expect(container.querySelector('.rail-foot')).toHaveTextContent('Not updating.'))
    heal()
    await act(async () => vi.advanceTimersByTimeAsync(20_000))
    await waitFor(() => expect(container.querySelector('.rail-foot')).toBeNull())
  })

  it('offers no sign-out where there is no sign-in', async () => {
    fakeApi()
    await renderAt('/')
    await onSource('live')
    await waitFor(() => expect(within(rail()).queryByRole('link', { name: 'Sign out' })).not.toBeInTheDocument())
  })
})
