// Live updates: the store on the API's `GET /events`, and back to polling whenever it is gone.
import { EVERY_RUN, type ExecutionFilters } from '../../src/api/executionQuery'
import { act, renderHook, waitFor } from '@testing-library/react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { SILENCE_MS } from '../../src/api/events'
import { ago, execution, fakeApi, stats, type FakeApi, type Stream } from './fakeApi'

type State = import('../../src/api/store').State

let hidden = false
let stop = () => {}

beforeEach(() => {
  vi.useFakeTimers({ shouldAdvanceTime: true })
  hidden = false
  Object.defineProperty(document, 'hidden', { configurable: true, get: () => hidden })
})

afterEach(() => {
  stop()
  Reflect.deleteProperty(document, 'hidden')
  vi.useRealTimers()
  vi.unstubAllGlobals()
})

/** A live store whose API serves the stream, open. */
async function following(api: FakeApi = fakeApi()) {
  api.streams ??= []
  vi.resetModules()
  const store = await import('../../src/api/store')
  const hook = renderHook(() => store.useStore((s) => s))
  const state = (): State => hook.result.current
  stop = store.start()
  await waitFor(() => expect(state().executions).toHaveLength(3))
  await waitFor(() => expect(state().pipelines.length).toBeGreaterThan(0))
  await waitFor(() => expect(api.streams).toHaveLength(1))
  return { api, store, state, streams: api.streams }
}

const pass = (ms: number) => act(async () => vi.advanceTimersByTimeAsync(ms))
const lists = (api: FakeApi) => api.sent('GET', /^\/executions$/).filter((c) => c.query.limit === '200').length
const row = (over: Parameters<typeof execution>[0]) => {
  const { runtime_params: _, ...listed } = execution(over)
  return listed
}
const last = (streams: Stream[]) => streams[streams.length - 1]
async function send(stream: Stream, name: string, data: unknown, id?: string) {
  await act(async () => {
    stream.send(name, data, id)
    await vi.advanceTimersByTimeAsync(1)
  })
}
async function hide(value: boolean) {
  hidden = value
  await act(async () => {
    document.dispatchEvent(new Event('visibilitychange'))
    await vi.advanceTimersByTimeAsync(1)
  })
}

describe('the stream', () => {
  it('replaces the polling once it tells something', async () => {
    const { api, state, streams } = await following()
    expect(state().pushed).toBe(false) // open, but nothing said yet: still polled

    await send(streams[0], 'executions', [row({ jobs_completed: 7 }), row({ execution_id: 'e-new-0009', created_at: ago(0) })])

    expect(state().pushed).toBe(true)
    // The new run first, the changed one in its place, the others as they were.
    expect(state().executions.map((e) => e.execution_id)).toEqual(['e-new-0009', 'e-run-0001', 'e-done-0002', 'e-old-0003'])
    expect(state().executions[1].jobs.completed).toBe(7)

    const before = lists(api)
    await pass(9_000)
    expect(lists(api)).toBe(before)
  })

  it('reads events cut anywhere, and passes over comments and events it does not know', async () => {
    const { state, streams } = await following()
    const event = `event: executions\ndata: ${JSON.stringify([row({ jobs_completed: 8 })])}\n\n`
    await act(async () => {
      streams[0].raw(': keep-alive\n\nevent: weather\ndata: {}\n\n')
      streams[0].raw(event.slice(0, 30))
      streams[0].raw(event.slice(30))
      await vi.advanceTimersByTimeAsync(1)
    })
    expect(state().executions.find((e) => e.execution_id === 'e-run-0001')?.jobs.completed).toBe(8)
  })

  it('is polled again when it ends, and opened again after a wait that doubles', async () => {
    const { api, state, streams } = await following()
    await send(streams[0], 'executions', [row({})])

    act(() => streams[0].end())
    await waitFor(() => expect(state().pushed).toBe(false))
    const before = lists(api)
    await pass(1_100)
    expect(streams).toHaveLength(2)
    // This one ends before it tells anything (a manager without its database).
    act(() => last(streams).end())
    await pass(1_500)
    expect(streams).toHaveLength(2)
    await pass(700)
    expect(streams).toHaveLength(3)
    await pass(2_000)
    expect(lists(api)).toBeGreaterThan(before)
  })

  it('has the version of the API read again when it comes back', async () => {
    const { api, state, streams } = await following()
    const asked = () => api.sent('GET', /^\/config$/).length
    await send(streams[0], 'executions', [row({})])
    expect(asked()).toBe(1) // read when the page started

    api.db.config = { ...api.db.config!, version: '10.0.0' }
    act(() => streams[0].end())
    await waitFor(() => expect(state().pushed).toBe(false))
    await pass(1_100)
    await send(last(streams), 'executions', [row({})])
    await waitFor(() => expect(state().config?.version).toBe('10.0.0'))
    await send(last(streams), 'executions', [row({ jobs_completed: 5 })])
    expect(asked()).toBe(2)
  })

  it('has the pipelines and the version read again after a hidden tab: another API may answer by then', async () => {
    const { api, state, streams } = await following()
    const asked = () => [api.sent('GET', /^\/pipelines$/).length, api.sent('GET', /^\/config$/).length]
    await send(streams[0], 'executions', [row({})])
    await hide(true)
    api.db.config = { ...api.db.config!, version: '10.0.0' }
    api.db.problems = ['pipelines/broken.py: SyntaxError']
    await hide(false)
    await waitFor(() => expect(state().problems).toEqual(['pipelines/broken.py: SyntaxError']))
    expect(state().config?.version).toBe('10.0.0')
    await send(last(streams), 'executions', [row({})])
    expect(asked()).toEqual([2, 2])
  })

  it('has the pipelines and the list read again when it comes back after it broke off', async () => {
    const { api, state, streams } = await following()
    const asked = () => api.sent('GET', /^\/pipelines$/).length
    // A run older than the list, which ends while there is no stream: no event will tell.
    await send(streams[0], 'executions', [row({}), row({ execution_id: 'e-ancient-01', created_at: ago(60 * 24 * 9), state: 'running' })])
    act(() => last(streams).end())
    await pass(1_100)
    const [reads, before] = [asked(), lists(api)]
    await send(last(streams), 'executions', [row({})])
    expect(streams).toHaveLength(2)
    expect([asked(), lists(api)]).toEqual([reads + 1, before + 1])
    expect(state().executions.map((e) => e.execution_id)).not.toContain('e-ancient-01')
  })

  it('has the pipelines read only every five minutes while it goes on, and once more when another API answered', async () => {
    const { api, state, streams } = await following()
    const asked = () => [api.sent('GET', /^\/pipelines$/).length, api.sent('GET', /^\/config$/).length]
    const on = async (quarters: number) => {
      for (let i = 0; i < quarters; i++) {
        last(streams).raw(': keep-alive\n\n')
        await pass(15_000)
      }
    }
    await send(streams[0], 'executions', [row({})])
    await on(19)
    expect(asked()).toEqual([1, 1])
    // Two APIs behind one address: the version is the new one's, the pipelines may be the old one's.
    const real = vi.mocked(fetch).getMockImplementation()!
    vi.mocked(fetch).mockImplementation(async (url, init) => {
      await new Promise((sent) => setTimeout(sent, 5))
      return real(url, init)
    })
    api.db.config = { ...api.db.config!, version: '10.0.0' }
    await on(1)
    await pass(10)
    expect(asked()).toEqual([2, 2])
    expect(state().config?.version).toBe('10.0.0')
    await on(1)
    await pass(10)
    expect(asked()).toEqual([3, 3])
    await on(5)
    expect(asked()).toEqual([3, 3])
  })

  it('asks for nothing when a tab that is signed out is shown', async () => {
    const { api, store } = await following()
    await hide(true)
    store.signOut()
    const before = api.calls.length
    await hide(false)
    expect(api.calls).toHaveLength(before)
  })

  it('is taken for dead when it goes quiet', async () => {
    const { state, streams } = await following()
    await send(streams[0], 'executions', [row({})])
    await pass(SILENCE_MS + 100)
    expect(state().pushed).toBe(false)
    expect(streams[0].open).toBe(false)
  })

  it('is asked for once of an API without it, and again after a sign-in', async () => {
    const api = fakeApi()
    vi.resetModules()
    const store = await import('../../src/api/store')
    stop = store.start()
    await waitFor(() => expect(api.sent('GET', /^\/events$/)).toHaveLength(1))
    await pass(60_000)
    expect(api.sent('GET', /^\/events$/)).toHaveLength(1)
    expect(lists(api)).toBeGreaterThan(5)

    api.streams = []
    sessionStorage.setItem('reflowfy.token', 'secret')
    store.reloadLive()
    await waitFor(() => expect(api.streams).toHaveLength(1))
    expect(api.sent('GET', /^\/events$/)[1].auth).toBe('Bearer secret')
  })

  it('is closed while the tab is hidden', async () => {
    const { api, state, streams } = await following()
    await send(streams[0], 'executions', [row({})])
    await hide(true)
    expect(streams[0].open).toBe(false)
    expect(state().pushed).toBe(false)
    const before = lists(api)
    await pass(40_000)
    expect([streams.length, lists(api)]).toEqual([1, before])

    await hide(false)
    expect(streams).toHaveLength(2)
    expect(lists(api)).toBeGreaterThan(before)
  })

  it('stops with the console', async () => {
    const { streams } = await following()
    stop()
    await pass(40_000)
    expect(streams).toHaveLength(1)
    expect(streams[0].open).toBe(false)
  })
})

describe('the list, still read now and then', () => {
  /** Until just before it is read again beside a stream that goes on. */
  async function rarely(streams: Stream[], quarters = 19) {
    for (let i = 0; i < quarters; i++) {
      last(streams).raw(': keep-alive\n\n')
      await pass(15_000)
    }
  }

  it('is read every five minutes while runs are pushed, and drops what was purged', async () => {
    const { api, state, streams } = await following()
    await send(streams[0], 'executions', [row({})])
    const before = lists(api)
    api.db.executions.pop()
    await rarely(streams)
    expect(lists(api)).toBe(before)
    expect(state().executions).toHaveLength(3)
    await rarely(streams, 2)
    expect(lists(api)).toBe(before + 1)
    expect(state().executions).toHaveLength(2)
  })

  /** The next answers of the list wait until the function it returns is called. */
  function holdTheList() {
    let answer = () => {}
    const real = vi.mocked(fetch).getMockImplementation()
    vi.mocked(fetch).mockImplementation(async (url, init) => {
      const response = await real!(url, init)
      if (/\/executions(\?|$)/.test(String(url))) await new Promise<void>((go) => (answer = go))
      return response
    })
    return () =>
      act(async () => {
        answer()
        await vi.advanceTimersByTimeAsync(1)
      })
  }

  it('does not undo what was pushed after it was asked for', async () => {
    const { api, state, streams } = await following()
    await send(streams[0], 'executions', [row({})])
    const before = lists(api)
    await rarely(streams)
    const answer = holdTheList()
    await rarely(streams, 1)
    expect(lists(api)).toBe(before + 1) // asked, not answered

    // One that has already ended, so nothing but its event says it is there.
    const fresh = row({ execution_id: 'e-new-0009', state: 'completed', created_at: ago(0) })
    await send(streams[0], 'executions', [fresh, row({ jobs_completed: 9 })])
    await answer()

    expect(state().executions.map((e) => e.execution_id)).toEqual(['e-new-0009', 'e-run-0001', 'e-done-0002', 'e-old-0003'])
    expect(state().executions[1].jobs.completed).toBe(9)
  })

  it('keeps an open run older than the page while it is followed, and drops it once it ended', async () => {
    const { api, state, streams } = await following()
    const has = () => state().executions.some((e) => e.execution_id === 'e-ancient-01')
    const ancient = { execution_id: 'e-ancient-01', created_at: ago(60 * 24 * 9) }
    await send(streams[0], 'executions', [row({ ...ancient, state: 'paused' })])
    const before = lists(api)
    await rarely(streams, 21)
    expect(lists(api)).toBeGreaterThan(before)
    expect(has()).toBe(true)

    await send(streams[0], 'executions', [row({ ...ancient, state: 'cancelled' })])
    expect(has()).toBe(true)
    await rarely(streams, 21)
    expect(has()).toBe(false)
  })

  it('drops an older run that ended while there was no stream', async () => {
    const { state, streams } = await following()
    const has = () => state().executions.some((e) => e.execution_id === 'e-ancient-01')
    await send(streams[0], 'executions', [row({ execution_id: 'e-ancient-01', created_at: ago(60 * 24 * 9), state: 'running' })])
    await hide(true)
    expect(has()).toBe(true)

    // It ends here, so the next stream has no reason to name it. Its first event comes before
    // the answer of the list, which is asked for at the same time.
    const answer = holdTheList()
    await hide(false)
    await send(last(streams), 'executions', [row({})])
    expect(state().pushed).toBe(true)
    await answer()
    expect(has()).toBe(false)
  })

  it('keeps the latest stats of a run opened by id that it does not have', async () => {
    const { api, store, state, streams } = await following()
    const old = execution({ execution_id: 'e-ancient-01', created_at: ago(60 * 24 * 9) })
    const page = renderHook(() => store.useWatchExecution('e-ancient-01'))
    await waitFor(() => expect(last(streams).execution).toBe('e-ancient-01'))
    await send(last(streams), 'execution', { ...stats(old), jobs_running: 5 })
    await send(last(streams), 'execution', { ...stats(old), jobs_running: 6 })
    const before = lists(api)
    await rarely(streams, 21)
    expect(lists(api)).toBeGreaterThan(before)
    expect(state().executions.find((e) => e.execution_id === 'e-ancient-01')?.jobs.running).toBe(6)
    page.unmount()
  })
})

describe('the Executions page', () => {
  it('shows a pushed row at once, and is read again after an event only, or every 15 s', async () => {
    const { api, store, streams } = await following()
    await send(streams[0], 'executions', [row({})])
    const page = renderHook(() => store.useExecutionPage(EVERY_RUN, 15))
    const reads = () => api.sent('GET', /^\/executions\/page$/).filter((c) => c.query.limit === '15').length
    const shown = () => page.result.current.rows.map((e) => e.execution_id)
    await waitFor(() => expect(shown()).toEqual(['e-run-0001', 'e-done-0002', 'e-old-0003']))
    await pass(3_100) // whatever came before the page opened is read by now
    const before = reads()

    await pass(6_000)
    expect(reads()).toBe(before)

    await send(streams[0], 'executions', [row({ jobs_completed: 9 })])
    expect(page.result.current.rows[0].jobs.completed).toBe(9) // the page itself not read yet
    expect(reads()).toBe(before)

    // A run started since: on the page with the read that follows its event.
    const fresh = execution({ execution_id: 'e-new-0009', created_at: ago(0) })
    api.db.executions.unshift(fresh)
    await send(streams[0], 'executions', [row({ execution_id: 'e-new-0009', created_at: fresh.created_at })])
    await pass(3_100)
    expect(reads()).toBe(before + 1)
    expect(shown()[0]).toBe('e-new-0009')

    streams[0].raw(': keep-alive\n\n')
    await pass(9_000)
    expect(reads()).toBe(before + 1)
    streams[0].raw(': keep-alive\n\n')
    await pass(9_000)
    expect(reads()).toBe(before + 2)
    page.unmount()
  })
})

describe('the counts beside the list', () => {
  it('are asked for with the filters alone, and again within 10 s of an event or a minute without', async () => {
    const { api, store, streams } = await following()
    await send(streams[0], 'executions', [row({})])
    const hook = renderHook((f: Partial<ExecutionFilters>) => store.useRunCounts({ ...EVERY_RUN, ...f }), { initialProps: {} })
    const reads = () => api.sent('GET', /^\/executions\/counts$/)
    await waitFor(() => expect(hook.result.current.total).toBe(3))
    expect(hook.result.current.counts?.states).toEqual({ running: 1, failed: 1, completed: 1 })
    hook.rerender({ sort: 'jobs', before: 'e-run-0001' }) // the same runs
    await pass(10_100)
    const before = reads().length
    for (let i = 0; i < 2; i++) {
      streams[0].raw(': keep-alive\n\n')
      await pass(10_000)
    }
    expect(reads()).toHaveLength(before)
    await send(streams[0], 'executions', [row({ jobs_completed: 9 })])
    await pass(10_100)
    expect(reads()).toHaveLength(before + 1)

    // For other filters the total is not known until it is read; the choices keep their counts.
    hook.rerender({ states: ['failed'] })
    expect(hook.result.current).toMatchObject({ total: null, counts: { total: 3 } })
    await waitFor(() => expect(hook.result.current.total).toBe(1))
    expect(reads().at(-1)!.query).toEqual({ state: 'failed' })
    hook.unmount()
  })
})

describe('the run on the screen', () => {
  it('has its stats pushed, over the one stream there is', async () => {
    const { api, store, state, streams } = await following()
    await send(streams[0], 'executions', [row({})])
    const page = renderHook(() => store.useWatchExecution('e-run-0001'))
    await waitFor(() => expect(page.result.current).toBe('ready'))
    await waitFor(() => expect(last(streams).execution).toBe('e-run-0001'))
    expect(streams.filter((s) => s.open)).toHaveLength(1)

    const asked = () => api.sent('GET', /\/stats$/).length
    const before = asked()
    await send(last(streams), 'execution', { ...stats(execution({})), jobs_running: 5 })
    expect(state().executions.find((e) => e.execution_id === 'e-run-0001')?.jobs.running).toBe(5)
    await pass(8_000)
    expect(asked()).toBe(before)

    page.unmount()
    await waitFor(() => expect(last(streams).execution).toBeNull())
    expect(streams.filter((s) => s.open)).toHaveLength(1)
  })

  it('goes on being sent its stats when a form over it, on the same run, closes', async () => {
    const { store, streams } = await following()
    const panel = renderHook(() => store.useWatchExecution('e-run-0001'))
    await waitFor(() => expect(last(streams).execution).toBe('e-run-0001'))
    const form = renderHook(() => store.useWatchExecution('e-run-0001'))
    form.unmount()
    await pass(100)
    expect(last(streams)).toMatchObject({ execution: 'e-run-0001', open: true })
    // The same stream all along: no reopening either.
    expect(streams.filter((s) => s.execution === 'e-run-0001')).toHaveLength(1)

    const other = renderHook(() => store.useWatchExecution('e-done-0002'))
    await waitFor(() => expect(last(streams).execution).toBe('e-done-0002'))
    other.unmount()
    await waitFor(() => expect(last(streams).execution).toBe('e-run-0001'))
    panel.unmount()
  })

  it('keeps what was pushed over an answer asked for before it', async () => {
    const { store, state, streams } = await following()
    let answer = () => {}
    const real = vi.mocked(fetch).getMockImplementation()
    vi.mocked(fetch).mockImplementation(async (url, init) => {
      const response = await real!(url, init)
      if (String(url).endsWith('/stats')) await new Promise<void>((go) => (answer = go))
      return response
    })
    const page = renderHook(() => store.useWatchExecution('e-run-0001'))
    await waitFor(() => expect(last(streams).execution).toBe('e-run-0001'))
    await send(last(streams), 'execution', { ...stats(execution({})), jobs_running: 9 })
    await act(async () => {
      answer()
      await vi.advanceTimersByTimeAsync(1)
    })
    expect(state().executions.find((e) => e.execution_id === 'e-run-0001')?.jobs.running).toBe(9)
    page.unmount()
  })
})

describe('a stream that takes the place of another', () => {
  const ancient = (state: 'running' | 'cancelled') => row({ execution_id: 'e-ancient-01', created_at: ago(60 * 24 * 9), state })
  const ids = (s: State) => s.executions.map((e) => e.execution_id)

  /** A run opened, on a stream that had told of an open run older than the list. */
  async function opened() {
    const all = await following()
    await send(all.streams[0], 'executions', [row({}), ancient('running')], 'f00.3')
    const page = renderHook(() => all.store.useWatchExecution('e-run-0001'))
    await waitFor(() => expect(last(all.streams).execution).toBe('e-run-0001'))
    return { ...all, page }
  }

  it('goes on from the last rows told, and keeps what it is not told again', async () => {
    const { api, state, streams, page } = await opened()
    expect(streams.map((s) => s.after)).toEqual([null, 'f00.3'])
    await send(last(streams), 'resumed', {})
    await send(last(streams), 'execution', { ...stats(execution({})), jobs_running: 5 })
    const before = lists(api)
    // The list is read only every 5 minutes while the stream goes on, as its comments say it does.
    for (let i = 0; i < 16; i++) {
      last(streams).raw(': keep-alive\n\n')
      await pass(20_000)
    }
    expect(lists(api)).toBeGreaterThan(before)
    expect(ids(state())).toContain('e-ancient-01')

    // Closed before any more rows came: from the same place.
    page.unmount()
    await waitFor(() => expect(last(streams).execution).toBeNull())
    expect(last(streams).after).toBe('f00.3')
    await send(last(streams), 'resumed', {})
    await send(last(streams), 'executions', [ancient('cancelled')], 'f00.4')
    expect(state().executions.find((e) => e.execution_id === 'e-ancient-01')?.state).toBe('cancelled')
  })

  it('that begins again instead has said which older runs are still open', async () => {
    const { state, streams, page } = await opened()
    await send(last(streams), 'executions', [row({})], 'ba4.1')
    // It may be another API, so the lists are read at once.
    await waitFor(() => expect(ids(state())).not.toContain('e-ancient-01'))
    page.unmount()
    await waitFor(() => expect(last(streams).after).toBe('ba4.1'))
  })

  it('goes on from nothing after a time without a stream', async () => {
    const { streams } = await following()
    await send(streams[0], 'executions', [row({})], 'f00.3')
    await hide(true)
    await hide(false)
    act(() => last(streams).end())
    await pass(1_100)
    expect(streams.map((s) => s.after)).toEqual([null, null, null])
  })

  it('asks a manager that gives no ids for everything', async () => {
    const { store, streams } = await following()
    await send(streams[0], 'executions', [row({})])
    const page = renderHook(() => store.useWatchExecution('e-run-0001'))
    await waitFor(() => expect(last(streams).execution).toBe('e-run-0001'))
    expect(last(streams).after).toBeNull()
    page.unmount()
  })
})

describe('polling', () => {
  /** Answers of a route (a path regex) wait, each until its function is called. */
  function hold(route: RegExp) {
    const waiting: (() => void)[] = []
    let on = true
    const real = vi.mocked(fetch).getMockImplementation()
    vi.mocked(fetch).mockImplementation(async (url, init) => {
      const held = on && route.test(String(url))
      const response = await real!(url, init)
      if (held) await new Promise<void>((go) => waiting.push(go))
      return response
    })
    return { waiting, off: () => (on = false) }
  }
  const answer = (go: () => void) =>
    act(async () => {
      go()
      await vi.advanceTimersByTimeAsync(1)
    })

  it.each([/\/stats\/errors/, /\/system\/health/, /\/analytics\/status/, /state=failed/])('shows the lists while %s is slow, and does not pile it up', async (slow) => {
    fakeApi()
    const { waiting } = hold(slow)
    vi.resetModules()
    const store = await import('../../src/api/store')
    const hook = renderHook(() => store.useStore((s) => s))
    stop = store.start()
    renderHook(() => store.useDay('', true)) // the Errors page is open
    await waitFor(() => expect(hook.result.current.loaded).toBe(true))
    await pass(20_000)
    expect(waiting).toHaveLength(1)
    // Taken for lost in the end, and asked for again.
    await pass(20_000)
    expect(waiting).toHaveLength(2)
  })

  it('does not undo a pause with an answer asked for before it', async () => {
    const { store, state } = await following()
    const { waiting, off } = hold(/\/archive\/jobs/)
    await pass(16_000)
    expect(waiting).toHaveLength(1)
    await act(async () => void (await store.pauseSchedules('orders_sync', 'nightly', '')))
    expect(state().schedules[0].paused).toBe(true)
    // Also when it comes before the one that is asked for after the pause.
    await answer(waiting[0])
    expect(state().schedules[0].paused).toBe(true)
    off()
    await waitFor(() => expect(waiting).toHaveLength(2))
    await answer(waiting[1])
    expect(state().schedules[0].paused).toBe(true)
  })

  it('does not undo a cancel with a list asked for before it', async () => {
    const api = fakeApi()
    api.streams = null
    vi.resetModules()
    const store = await import('../../src/api/store')
    const hook = renderHook(() => store.useStore((s) => s))
    stop = store.start()
    await waitFor(() => expect(hook.result.current.loaded).toBe(true))
    const run = () => hook.result.current.executions.find((e) => e.execution_id === 'e-run-0001')?.state
    const { waiting, off } = hold(/\/executions\?limit=200/)
    await pass(3_100)
    expect(waiting).toHaveLength(1)
    off()
    await act(async () => void (await store.cancelExecution('e-run-0001')))
    await waitFor(() => expect(run()).toBe('cancelled'))
    await answer(waiting[0])
    expect(run()).toBe('cancelled')
  })

  it.each(['with', 'without'])('says that jobs of a cancelled run still run only while it is on the screen, %s the stream', async (how) => {
    const api = fakeApi()
    if (how === 'with') api.streams = []
    const over = Object.assign(api.db.executions[0], { state: 'cancelled', total_jobs: 10, jobs_completed: 2, jobs_failed: 0, completed_at: ago(1) })
    api.db.stats.set('e-run-0001', stats(over, { jobs_pending: 0, jobs_running: 3, jobs_cancelled: 5 }))
    vi.resetModules()
    const store = await import('../../src/api/store')
    const hook = renderHook(() => store.useStore((s) => s))
    stop = store.start()
    await waitFor(() => expect(hook.result.current.loaded).toBe(true))
    const jobs = () => hook.result.current.executions.find((e) => e.execution_id === 'e-run-0001')!.jobs
    const told = async () => {
      await pass(3_100)
      if (how === 'with') await send(last(api.streams!), 'executions', [row(over)])
    }
    const page = renderHook(() => store.useWatchExecution('e-run-0001'))
    await waitFor(() => expect(jobs().running).toBe(3))
    // Only the list goes on answering.
    const back = api.fail('GET', /\/stats$/, 502)
    await told()
    expect(jobs()).toMatchObject({ running: 3, cancelled: 5 })
    back()

    // They end as cancelled once the panel is closed: no list row tells that.
    page.unmount()
    await told()
    expect(jobs()).toMatchObject({ running: 0, cancelled: 8 })
  })
})
