// The parts of the console that are fetched after its first page.
import { afterEach, describe, expect, it, vi } from 'vitest'
import { part } from '../../src/components/Later'
import { calendar, fetchTheRest, pages, runPanel } from '../../src/components/parts'

const Shown = () => null

describe('a part', () => {
  it('is fetched once, tells who waits for it, and is asked for again after a failure', async () => {
    const get = vi.fn().mockRejectedValueOnce(new Error('gone')).mockResolvedValue(Shown)
    const one = part<object>(get)
    const changed = vi.fn()
    one.watch(changed)
    await expect(one.load()).rejects.toThrow('gone')
    expect(one.code()).toBeNull()
    await one.load()
    await one.load()
    expect(one.code()).toBe(Shown)
    expect(get).toHaveBeenCalledTimes(2)
    expect(changed).toHaveBeenCalledTimes(1)
  })
})

describe('the rest', () => {
  afterEach(() => void vi.useRealTimers())

  const every = [runPanel, calendar, ...Object.values(pages)]

  it('is fetched one part at a time, and no more once the console is left', async () => {
    vi.useFakeTimers()
    const load = every.map((p) => vi.spyOn(p, 'load').mockResolvedValue())
    const fetched = () => load.filter((l) => l.mock.calls.length > 0).length
    const stop = fetchTheRest()
    // The first page is drawn before anything else is asked for.
    await vi.advanceTimersByTimeAsync(900)
    expect(fetched()).toBe(0)
    await vi.advanceTimersByTimeAsync(100)
    await vi.advanceTimersToNextTimerAsync()
    expect(fetched()).toBe(1)
    await vi.advanceTimersToNextTimerAsync()
    expect(fetched()).toBe(2)
    stop()
    await vi.runAllTimersAsync()
    expect(fetched()).toBeLessThanOrEqual(3)
    expect(fetched()).toBeLessThan(every.length)
  })

  it('stops at a part that cannot be had: the next ones would not be either', async () => {
    vi.useFakeTimers()
    const load = every.map((p) => vi.spyOn(p, 'load').mockRejectedValue(new Error('gone')))
    fetchTheRest()
    await vi.runAllTimersAsync()
    expect(load.flatMap((l) => l.mock.calls)).toHaveLength(1)
  })
})
