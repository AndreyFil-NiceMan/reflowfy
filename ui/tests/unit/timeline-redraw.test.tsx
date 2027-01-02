// The timeline holds up to 2,000 runs: what does not change them must not lay them out again.
import { act, fireEvent, screen, waitFor } from '@testing-library/react'
import { beforeEach, expect, it, vi } from 'vitest'
import { execution, fakeApi } from './fakeApi'
import { onSource, renderAt } from './render'

const laidOut = vi.hoisted(() => [] as string[])
vi.mock('../../src/lib/timeline', async (original) => {
  const real = await original<typeof import('../../src/lib/timeline')>()
  return {
    ...real,
    layOut: (...args: Parameters<typeof real.layOut>) => {
      laidOut.push(args[0][0].pipeline_name)
      return real.layOut(...args)
    },
  }
})

const plot = () => screen.getByRole('group', { name: /^Run timeline/ })
const ago = (minutes: number) => new Date(Date.now() - minutes * 60_000).toISOString().replace('Z', '')
const RUNS = ['orders_sync', 'billing'].map((pipeline_name) => execution({ execution_id: `e-${pipeline_name}`, pipeline_name, created_at: ago(60) }))

/** jsdom has no layout: the axis starts at 200. */
const placeAxis = () => {
  document.querySelector('.rt-axis .rt-track')!.getBoundingClientRect = () => ({ left: 200, right: 1100, width: 900, top: 0, bottom: 32, height: 32, x: 200, y: 0, toJSON: () => null })
}

/** The Overview with both runs drawn, and time for what follows between two ticks of its clock (5 s). */
async function overview() {
  const api = fakeApi()
  api.streams = []
  api.db.executions = structuredClone(RUNS)
  await renderAt('/')
  await onSource('live')
  await waitFor(() => expect(document.querySelectorAll('.rt-bar[data-run]')).toHaveLength(2))
  placeAxis()
  return api
}

beforeEach(() => void vi.useFakeTimers({ toFake: ['Date', 'setInterval', 'clearInterval'] }))

it('is not laid out again as the pointer moves over it, points at a run or draws a range', async () => {
  await overview()
  plot().setPointerCapture = () => undefined
  await act(() => new Promise((done) => setTimeout(done, 400)))
  laidOut.length = 0
  for (let x = 300; x < 400; x += 10) fireEvent.pointerMove(plot(), { clientX: x, clientY: 50 })
  expect(document.querySelector('.rt-cross')).toBeInTheDocument()
  fireEvent.pointerEnter(document.querySelector('[data-run="e-billing"]')!)
  expect(document.querySelector('.rt-tip')).toHaveTextContent('billing')
  fireEvent.pointerDown(plot(), { clientX: 400, clientY: 50, button: 0 })
  for (let x = 410; x < 500; x += 10) fireEvent.pointerMove(plot(), { clientX: x, clientY: 50 })
  expect(document.querySelector('.rt-brush')).toBeInTheDocument()
  expect(laidOut).toEqual([])
})

it("lays out only the pipeline an event is about", async () => {
  const api = await overview()
  await waitFor(() => expect(api.streams).toHaveLength(1))
  await act(() => new Promise((done) => setTimeout(done, 400)))
  laidOut.length = 0
  act(() => api.streams![0].send('executions', [{ ...RUNS[1], jobs_completed: 9 }]))
  await waitFor(() => expect(laidOut).toContain('billing'))
  expect(laidOut).not.toContain('orders_sync')
})

it('asks for the numbers of the open runs it stops at, not of those it passes', async () => {
  const api = await overview()
  const asked = () => api.sent('GET', /^\/executions\/e-billing\/stats$/).length
  await waitFor(() => expect(asked()).toBe(1))
  // Back past the run and over it again, in one go of the wheel.
  for (let i = 0; i < 3; i++) {
    fireEvent.click(screen.getByRole('button', { name: 'Zoom in' }))
    fireEvent.click(screen.getByRole('button', { name: 'Move back in time' }))
    fireEvent.click(screen.getByRole('button', { name: 'Back to live' }))
  }
  await act(() => new Promise((done) => setTimeout(done, 400)))
  expect(asked()).toBeLessThanOrEqual(2)
})

it('lays out the rows off the screen once, where a zoom stops, not at each step of it', async () => {
  // jsdom has no layout: billing is said to be scrolled far off the screen.
  const tell = new Map<Element, (all: { isIntersecting: boolean }[]) => void>()
  vi.stubGlobal(
    'IntersectionObserver',
    class {
      private seen: (all: { isIntersecting: boolean }[]) => void
      constructor(seen: (all: { isIntersecting: boolean }[]) => void) {
        this.seen = seen
      }
      observe(el: Element) {
        tell.set(el, this.seen)
      }
      disconnect() {}
    },
  )
  await overview()
  const row = (name: string) => document.querySelector(`[data-pipeline="${name}"]`)!
  const left = (name: string) => row(name).querySelector<HTMLElement>('.rt-bar')!.style.left
  act(() => tell.get(row('billing'))!([{ isIntersecting: false }]))
  await act(() => new Promise((done) => setTimeout(done, 400)))
  laidOut.length = 0
  // The zoom stops when this clock says so: on a slow machine the real one ran out between two steps.
  vi.useFakeTimers({ toFake: ['Date', 'setInterval', 'clearInterval', 'setTimeout', 'clearTimeout'] })
  for (let i = 0; i < 5; i++) fireEvent.wheel(plot(), { deltaY: -20, ctrlKey: true, clientX: 600 })
  expect(laidOut).toEqual(Array(5).fill('orders_sync'))
  act(() => void vi.advanceTimersByTime(400))
  expect(left('billing')).toBe(left('orders_sync'))
  expect(laidOut.filter((name) => name === 'billing')).toHaveLength(1)
  // Scrolled to while the range moves, it is drawn as it should be at once.
  fireEvent.wheel(plot(), { deltaY: -20, ctrlKey: true, clientX: 600 })
  expect(left('billing')).not.toBe(left('orders_sync'))
  act(() => tell.get(row('billing'))!([{ isIntersecting: true }]))
  expect(left('billing')).toBe(left('orders_sync'))
  vi.unstubAllGlobals()
})

it('is not laid out again by a clock that moves the bars less than a pixel, nor by a read that says the same', async () => {
  const api = await overview()
  await act(() => new Promise((done) => setTimeout(done, 400)))
  const lists = () => api.sent('GET', /^\/(executions|pipelines|schedules)$/).length
  const asked = lists()
  const left = () => document.querySelector<HTMLElement>('[data-run="e-billing"]')!.style.left
  const before = left()
  laidOut.length = 0
  // The lists are read again every 15 s, and a pixel of the last 6 hours is 25 s.
  for (let s = 0; s < 20; s++) await act(() => vi.advanceTimersByTimeAsync(1000))
  expect(lists()).toBeGreaterThan(asked)
  expect(laidOut).toEqual([])
  for (let s = 0; s < 40; s++) await act(() => vi.advanceTimersByTimeAsync(1000))
  expect(left()).not.toBe(before)
  expect(laidOut.length).toBeLessThanOrEqual(3 * RUNS.length)
})

it('draws a range of many pages at the first and at the end, not at each page', async () => {
  const api = fakeApi()
  api.streams = []
  api.db.executions = Array.from({ length: 1500 }, (_, i) => execution({ execution_id: `r${String(i).padStart(4, '0')}`, state: 'completed', created_at: ago(10 + i / 5), completed_at: ago(9.9 + i / 5), jobs_completed: 1, total_jobs: 1 }))
  // Each answer comes by itself, as over a network.
  api.fetch.mockImplementation(async (...args: Parameters<typeof api.answer>) => {
    await new Promise((done) => setTimeout(done, 20))
    return api.answer(...args)
  })
  await renderAt('/')
  await onSource('live')
  const runs = () => screen.getByRole('region', { name: 'Timeline' })
  await waitFor(() => expect(runs()).toHaveTextContent('200 runs'))
  laidOut.length = 0
  await waitFor(() => expect(runs()).toHaveTextContent('1,500 runs'), { timeout: 5000 })
  expect(api.sent('GET', /^\/executions$/).filter((c) => c.query.before).length).toBeGreaterThanOrEqual(7)
  expect(laidOut.length).toBeLessThanOrEqual(3)
})

it('words a run that has just begun by the time as it is, though its bar is not laid out again', async () => {
  const api = fakeApi()
  api.streams = []
  api.db.executions = [execution({ execution_id: 'young', created_at: ago(0), total_jobs: 6000, jobs_dispatched: 42, jobs_completed: 40 })]
  await renderAt('/')
  await onSource('live')
  const bar = await waitFor(() => document.querySelector<HTMLElement>('[data-run="young"]')!)
  await act(() => new Promise((done) => setTimeout(done, 400)))
  placeAxis()
  fireEvent.pointerMove(plot(), { clientX: 600, clientY: 50 })
  fireEvent.pointerEnter(bar)
  laidOut.length = 0
  for (let s = 0; s < 20; s++) await act(() => vi.advanceTimersByTimeAsync(1000))
  expect(laidOut).toEqual([])
  expect(document.querySelector('.rt-tip')).toHaveTextContent(/Running for(19|2\d)s/)
  expect(bar).toHaveAccessibleName(/, (19|2\d)s, 6,000 jobs/)
  // 40 jobs in 20 s: the rest takes 50 minutes. By the time it was laid out, two.
  const [, hours, minutes] = /done .*?(\d\d):(\d\d)$/.exec(document.querySelector('.rt-eta')!.textContent!)!
  const left = (Number(hours) * 60 + Number(minutes) - new Date().getHours() * 60 - new Date().getMinutes() + 24 * 60) % (24 * 60)
  expect(left).toBeGreaterThan(40)
  expect(left).toBeLessThan(65)
})
