// A deployment has many pipelines, and each row holds links, icons and tooltips: what does not
// change a row must not draw it again.
import { act, screen, waitFor } from '@testing-library/react'
import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import { sameValues } from '../../src/lib/sameValues'
import { ago, execution, fakeApi, listedPipeline } from './fakeApi'
import { onSource, renderAt } from './render'

/** The pipelines whose row was drawn, and those whose links in it were. */
const drawn = vi.hoisted(() => [] as string[])
const linked = vi.hoisted(() => [] as string[])
vi.mock('../../src/components/RunPipelineLink', async (original) => {
  const { RunPipelineLink } = await original<typeof import('../../src/components/RunPipelineLink')>()
  return {
    RunPipelineLink: (props: Parameters<typeof RunPipelineLink>[0]) => {
      linked.push(props.p.name)
      return <RunPipelineLink {...props} />
    },
  }
})
vi.mock('../../src/lib/pipelines', async (original) => {
  const real = await original<typeof import('../../src/lib/pipelines')>()
  return {
    ...real,
    nextSchedule: (p: Parameters<typeof real.nextSchedule>[0]) => {
      drawn.push(p.name)
      return real.nextSchedule(p)
    },
  }
})

const NAMES = ['billing', 'mailer', 'orders']
const row = (name: string) => screen.getByRole('link', { name }).closest('tr')!

/** Three pipelines, each with a run that ended, and everything the page asks for on opening read. */
async function pipelines() {
  const api = fakeApi()
  api.streams = []
  api.db.pipelines = NAMES.map((name) => listedPipeline({ name, description: `The ${name}` }))
  api.db.schedules = [{ ...api.db.schedules[0], pipeline_name: 'mailer', paused: false, next_run_at: ago(-10) }]
  api.db.executions = NAMES.map((pipeline_name, i) => execution({ execution_id: `e-${pipeline_name}`, pipeline_name, state: 'completed', created_at: ago(5 + i), completed_at: ago(4 + i) }))
  const { user } = await renderAt('/pipelines')
  await onSource('live')
  await waitFor(() => expect(row('orders')).toHaveTextContent('Completed7 min ago'))
  await waitFor(() => expect(api.streams).toHaveLength(1))
  await act(() => vi.advanceTimersByTimeAsync(400))
  drawn.length = linked.length = 0
  return { api, user }
}

beforeEach(() => void vi.useFakeTimers({ shouldAdvanceTime: true }))
afterEach(() => void vi.useRealTimers())

it('draws no row again for a letter typed in the filter', async () => {
  const { user } = await pipelines()
  await user.type(screen.getByRole('textbox', { name: 'Filter pipelines' }), 'the')
  await user.type(screen.getByRole('textbox', { name: 'Filter pipelines' }), ' orders')
  expect(screen.queryByRole('link', { name: 'billing' })).toBeNull()
  expect(row('orders')).toBeInTheDocument()
  expect([...drawn, ...linked]).toEqual([])
})

it('draws only the row of the pipeline an event is about', async () => {
  const { api } = await pipelines()
  act(() => api.streams![0].send('executions', [execution({ execution_id: 'e-new', pipeline_name: 'mailer', created_at: ago(0) })]))
  await waitFor(() => expect(row('mailer')).toHaveTextContent('Running'))
  expect(new Set(drawn)).toEqual(new Set(['mailer']))
  // A run changes nothing of the pipeline itself.
  expect(linked).toEqual([])
})

it('draws only the row that a new read of the list changed', async () => {
  const { api } = await pipelines()
  const asked = api.sent('GET', /^\/pipelines$/).length
  api.db.pipelines = api.db.pipelines.map((p) => (p.name === 'billing' ? { ...p, description: 'Bills, by month' } : p))
  await act(() => vi.advanceTimersByTimeAsync(5 * 60_000 + 16_000))
  expect(api.sent('GET', /^\/pipelines$/).length).toBeGreaterThan(asked)
  await waitFor(() => expect(row('billing')).toHaveTextContent('Bills, by month'))
  expect(new Set(drawn)).toEqual(new Set(['billing']))
})

it('keeps the times current in rows that are not drawn again', async () => {
  await pipelines()
  expect(row('mailer')).toHaveTextContent(/in (9|10) min/)
  await act(() => vi.advanceTimersByTimeAsync(180_000))
  expect(row('orders')).toHaveTextContent('Completed10 min ago')
  expect(row('mailer')).toHaveTextContent(/in (6|7) min/)
  expect([...drawn, ...linked]).toEqual([])
})

it.each([
  [{ a: [1, { b: null }] }, { a: [1, { b: null }] }, true],
  [{ a: 1 }, { a: 2 }, false],
  [{ a: undefined }, { b: undefined }, false],
  [{ a: 1 }, { a: 1, b: 2 }, false],
  [[1, 2], [1], false],
  [[], {}, false],
  [null, {}, false],
  [1n, 1n, true],
])('says whether %o and %o are the same values', (a, b, same) => expect(sameValues(a, b)).toBe(same))
