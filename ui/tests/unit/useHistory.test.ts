import { act, renderHook } from '@testing-library/react'
import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import { fakeApi } from './fakeApi'

beforeEach(() => vi.useFakeTimers())
afterEach(() => vi.useRealTimers())

/** A read on a live console, its fresh module's store started. */
async function live() {
  vi.resetModules()
  fakeApi()
  const store = await import('../../src/api/store')
  const { useHistory } = await import('../../src/api/useHistory')
  const stop = store.start()
  await vi.waitFor(() => expect(renderHook(() => store.useStore((s) => s.source)).result.current).toBe('live'))
  return { useHistory, stop }
}

const pass = (ms: number) => act(() => vi.advanceTimersByTimeAsync(ms))

it('reads again as long as it is told to, keeping what is shown meanwhile', async () => {
  const { useHistory, stop } = await live()
  let n = 0
  const load = vi.fn(async () => ++n)
  const { result, unmount } = renderHook(() => useHistory('k', load, () => 0, true, (data) => (data === 3 ? null : 1_000)))
  await pass(0)
  expect(result.current.data).toBe(1)
  await pass(999)
  expect(result.current).toEqual({ data: 1, loading: false, error: null })
  await pass(1)
  expect(result.current.data).toBe(2)
  await pass(10_000)
  expect(result.current.data).toBe(3)
  expect(load).toHaveBeenCalledTimes(3)
  unmount()
  stop()
})

it('keeps what it read beside the error of a read that fails, but not for another key', async () => {
  const { useHistory, stop } = await live()
  let n = 0
  const load = vi.fn(async () => {
    n += 1
    if (n > 1) throw new Error('down')
    return n
  })
  const { result, rerender, unmount } = renderHook(({ key }) => useHistory(key, load, () => 0, true, () => 1_000), { initialProps: { key: 'a' } })
  await pass(0)
  await pass(1_000)
  expect(result.current).toEqual({ data: 1, loading: false, error: 'down' })
  rerender({ key: 'b' })
  await pass(0)
  expect(result.current).toEqual({ data: null, loading: false, error: 'down' })
  unmount()
  stop()
})

it('rests in a hidden tab, and asks at once when it is shown if it is due', async () => {
  const { useHistory, stop } = await live()
  let hidden = false
  Object.defineProperty(document, 'hidden', { configurable: true, get: () => hidden })
  const hide = (value: boolean) => {
    hidden = value
    act(() => void document.dispatchEvent(new Event('visibilitychange')))
  }
  const load = vi.fn(async () => 1)
  const { unmount } = renderHook(() => useHistory('k', load, () => 0, true, () => 10_000))
  await pass(0)
  hide(true)
  await pass(60_000)
  expect(load).toHaveBeenCalledTimes(1)
  hide(false)
  expect(load).toHaveBeenCalledTimes(2)
  await pass(0)
  // Not due yet: it waits for its time.
  hide(true)
  hide(false)
  expect(load).toHaveBeenCalledTimes(2)
  await pass(10_000)
  expect(load).toHaveBeenCalledTimes(3)
  unmount()
  stop()
  Reflect.deleteProperty(document, 'hidden')
})

it('stops with the screen', async () => {
  const { useHistory, stop } = await live()
  const load = vi.fn(async () => 1)
  const { unmount } = renderHook(() => useHistory('k', load, () => 0, true, () => 1_000))
  await pass(0)
  unmount()
  await pass(5_000)
  expect(load).toHaveBeenCalledTimes(1)
  stop()
})

it('reads once more when its signal changes, after the read under way, and not when it stays', async () => {
  const { useHistory, stop } = await live()
  let n = 0
  const load = vi.fn(async () => {
    const mine = ++n
    await new Promise((done) => setTimeout(done, 1_500))
    return mine
  })
  const { result, rerender, unmount } = renderHook(({ signal }) => useHistory('k', load, () => 0, true, undefined, signal), { initialProps: { signal: '0' } })
  // It moves every second, faster than an answer comes.
  await pass(1_000)
  rerender({ signal: '1' })
  await pass(500)
  expect(result.current.data).toBe(1)
  await pass(500)
  rerender({ signal: '2' })
  await pass(10_000)
  expect(result.current.data).toBe(3)
  expect(load).toHaveBeenCalledTimes(3)
  rerender({ signal: '2' })
  await pass(10_000)
  expect(load).toHaveBeenCalledTimes(3)
  // Nothing was under way: it asks at once.
  rerender({ signal: '3' })
  expect(load).toHaveBeenCalledTimes(4)
  await pass(1_500)
  expect(result.current.data).toBe(4)
  unmount()
  stop()
})
