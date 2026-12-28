// Only the words that tell a time go on with the clock: a table of many schedules is not drawn for them.
import { act, screen, waitFor } from '@testing-library/react'
import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import { ago, execution, fakeApi } from './fakeApi'
import { onSource, renderAt } from './render'

const drawn = vi.hoisted(() => [] as string[])
vi.mock('../../src/lib/pipelines', async (original) => {
  const real = await original<typeof import('../../src/lib/pipelines')>()
  return {
    ...real,
    lastRunState: (...args: Parameters<typeof real.lastRunState>) => {
      drawn.push(args[0].schedule_name)
      return real.lastRunState(...args)
    },
  }
})

beforeEach(() => void vi.useFakeTimers({ shouldAdvanceTime: true }))
afterEach(() => void vi.useRealTimers())

it.each([
  ['', () => screen.getByRole('row', { name: /nightly/ }), /in [1-5]\ds/],
  ['?schedule=orders_sync/nightly', () => screen.getByRole('dialog', { name: 'nightly' }), /Runs in [1-5]\ds/],
])('counts down by the server’s clock and draws no schedule again: /schedules%s', async (address, shown, words) => {
  const api = fakeApi()
  // This computer is ten minutes behind.
  api.ahead = 600_000
  api.streams = []
  api.db.executions = [execution({ execution_id: 'e-last', state: 'completed', created_at: ago(5), completed_at: ago(4) })]
  api.db.schedules = [{ ...api.db.schedules[0], last_execution_id: 'e-last', next_run_at: ago(-10.9) }]
  await renderAt(`/schedules${address}`)
  await onSource('live')
  await waitFor(() => expect(shown()).toHaveTextContent(words))
  await act(() => vi.advanceTimersByTimeAsync(400))
  const before = shown().textContent
  drawn.length = 0
  await act(() => vi.advanceTimersByTimeAsync(2500))
  expect(shown().textContent).not.toBe(before)
  expect(drawn).toEqual([])
})
