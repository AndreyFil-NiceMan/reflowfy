// A component is drawn again when what it reads from the store changes, not at every commit: while
// runs are open the API sends an event a second.
import { act, render, screen } from '@testing-library/react'
import { Profiler } from 'react'
import { MemoryRouter } from 'react-router-dom'
import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import { EXECUTIONS } from '../../src/api/mockData'
import { commit, state, useStore, type State } from '../../src/api/state'
import { CommandPalette } from '../../src/components/overlays'
import { PastRun } from '../../src/components/PastRun'
import { ErrorsTab } from '../../src/components/RunTabs'
import { purgedRun } from './fakeApi'

const drawn = vi.fn()
beforeEach(() => {
  drawn.mockClear()
  commit({ executions: EXECUTIONS.slice(0, 2), problems: [] })
})
afterEach(() => void vi.useRealTimers())

function Shows({ select }: { select: (s: State) => unknown }) {
  const value = useStore(select)
  drawn()
  return <output>{JSON.stringify(value)}</output>
}
const shown = () => screen.getByRole('status').textContent

it('is drawn again only when what it selects changes', () => {
  render(<Shows select={(s) => s.problems.length} />)
  drawn.mockClear()
  act(() => commit({ executions: [...state().executions] }))
  act(() => commit({ problems: [] }))
  expect(drawn).not.toHaveBeenCalled()
  act(() => commit({ problems: ['a.py'] }))
  expect(drawn).toHaveBeenCalledTimes(1)
  expect(shown()).toBe('1')
})

it('reads with the props of the last render, also at a commit after it', () => {
  const at = (i: number) => (s: State) => s.problems[i] ?? null
  act(() => commit({ problems: ['a', 'b'] }))
  const { rerender } = render(<Shows select={at(0)} />)
  rerender(<Shows select={at(1)} />)
  expect(shown()).toBe('"b"')
  act(() => commit({ problems: ['a', 'c'] }))
  expect(shown()).toBe('"c"')
})

it('does not loop on a selector that builds a new array', () => {
  const refused = vi.spyOn(console, 'error')
  render(<Shows select={(s) => s.problems.map((p) => p)} />)
  act(() => commit({ problems: ['a'] }))
  expect(shown()).toBe('["a"]')
  expect(refused).not.toHaveBeenCalled()
})

it('asks a selector that reads the clock again at every commit', () => {
  vi.useFakeTimers({ toFake: ['Date'] })
  const due = Date.now() + 1000
  render(<Shows select={() => due <= Date.now()} />)
  vi.setSystemTime(due)
  act(() => commit({}))
  expect(shown()).toBe('true')
})

it('does no work in the closed palette when the runs change', () => {
  render(
    <Profiler id="palette" onRender={drawn}>
      <CommandPalette open={false} onClose={() => undefined} onGuide={() => undefined} onLeave={() => undefined} />
    </Profiler>,
    { wrapper: MemoryRouter },
  )
  drawn.mockClear()
  act(() => commit({ executions: [...state().executions] }))
  expect(drawn).not.toHaveBeenCalled()
})

it('counts up how long ago an error was seen, without anything new about the run', () => {
  vi.useFakeTimers()
  const seen = new Date().toISOString()
  const groups = [{ error_type: 'TimeoutError', retry_type: null, message: 'timed out', count: 2, first_seen: seen, last_seen: seen, sample_job_id: '' }]
  render(<ErrorsTab e={EXECUTIONS[0]} errors={{ groups, failed: false, again: () => undefined }} ask={() => undefined} set={() => undefined} />)
  act(() => void vi.advanceTimersByTime(10_000))
  expect(screen.getByText(/last 10s ago/)).toBeInTheDocument()
})

it('counts up how long ago a run of the history started', () => {
  vi.useFakeTimers()
  const { detail } = purgedRun()
  const begun = new Date().toISOString()
  const run = { ...detail, execution: { ...detail.execution, started_at: begun } }
  render(<PastRun run={run} set={() => undefined} />, { wrapper: MemoryRouter })
  act(() => void vi.advanceTimersByTime(10_000))
  expect(screen.getByText('10s ago')).toBeInTheDocument()
})
