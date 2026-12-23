import { fireEvent, render, screen, within } from '@testing-library/react'
import { createMemoryRouter, RouterProvider } from 'react-router-dom'
import { describe, expect, it } from 'vitest'
import { EXECUTIONS, PIPELINES, SCHEDULES } from '../../src/api/mockData'
import { RunTimeline } from '../../src/components/RunTimeline'
import { ThroughputChart } from '../../src/components/ThroughputChart'
import type { Execution, Schedule, ThroughputBucket } from '../../src/api/types'

const NOW = Date.parse('2026-12-17T12:00:00Z')
const H = 3_600_000
const iso = (t: number) => new Date(t).toISOString()
const [A, B, C] = PIPELINES

const run = (over: Partial<Execution>): Execution => ({
  ...EXECUTIONS[6],
  jobs: { ...EXECUTIONS[6].jobs, failed: 0 },
  ...over,
})
const schedule = (over: Partial<Schedule>): Schedule => ({ ...SCHEDULES[0], ...over })

function timeline(executions: Execution[], schedules: Schedule[] = []) {
  const router = createMemoryRouter(
    [{ path: '*', element: <RunTimeline executions={executions} pipelines={PIPELINES} schedules={schedules} now={NOW} /> }],
    { initialEntries: ['/'] },
  )
  render(<RouterProvider router={router} />)
  return router
}

describe('RunTimeline', () => {
  it('draws runs of the last six hours and the next scheduled ones, running pipelines first', () => {
    const router = timeline(
      [
        run({ execution_id: 'done', pipeline_name: A.name, state: 'completed', created_at: iso(NOW - 2 * H), completed_at: iso(NOW - H), total_jobs: 1200 }),
        run({
          execution_id: 'live',
          pipeline_name: B.name,
          state: 'running',
          created_at: iso(NOW - 30 * 60_000),
          completed_at: null,
          jobs: { ...EXECUTIONS[6].jobs, failed: 3 },
        }),
        run({ execution_id: 'old', pipeline_name: C.name, state: 'completed', created_at: iso(NOW - 20 * H), completed_at: iso(NOW - 19 * H) }),
        run({ execution_id: 'weird', pipeline_name: A.name, state: 'mystery' as never, created_at: iso(NOW - 3 * H), completed_at: iso(NOW - 3 * H) }),
      ],
      [
        schedule({ pipeline_name: C.name, schedule_name: 'soon', paused: false, next_run_at: iso(NOW + 20 * 60_000) }),
        schedule({ pipeline_name: C.name, schedule_name: 'held', paused: true, next_run_at: iso(NOW + 10 * 60_000) }),
        schedule({ pipeline_name: A.name, schedule_name: 'later', paused: false, next_run_at: iso(NOW + 5 * H) }),
      ],
    )
    const panel = screen.getByRole('region', { name: 'Run timeline' })
    expect(panel).toHaveTextContent('3 pipelines')
    const names = within(panel)
      .getAllByRole('link')
      .map((l) => l.textContent)
    expect(names[0]).toBe(B.name)
    expect(names.slice(1)).toEqual([A.name, C.name].sort())

    const live = screen.getByRole('button', { name: new RegExp(`^${B.name}: Running`) })
    expect(live).toHaveClass('tl-running', 'tl-has-fail')
    expect(live).toHaveAccessibleName(expect.stringContaining('3 failed'))
    const done = screen.getByRole('button', { name: new RegExp(`^${A.name}: Completed`) })
    expect(done).toHaveAccessibleName(expect.stringContaining('1,200 jobs'))
    expect(done).not.toHaveClass('tl-has-fail')
    expect(screen.getByRole('button', { name: /mystery/ })).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: /old/ })).not.toBeInTheDocument()
    expect(panel.querySelectorAll('.tl-scheduled[title]')).toHaveLength(1)
    expect(panel.querySelector('.tl-scheduled[title]')?.getAttribute('title')).toContain(`${C.name} / soon`)

    fireEvent.click(live)
    expect(router.state.location.pathname).toBe('/executions/live')
  })

  it('shows an empty axis when nothing ran', () => {
    timeline([])
    expect(screen.getByRole('region', { name: 'Run timeline' })).toHaveTextContent('0 pipelines')
    expect(screen.getByText('Now')).toBeInTheDocument()
  })
})

const buckets = (n: number, failedAt: number[] = []): ThroughputBucket[] =>
  Array.from({ length: n }, (_, i) => ({ at: iso(NOW - (n - i) * 600_000), completed: 100 + i * 10, failed: failedAt.includes(i) ? 40 : 0 }))

describe('ThroughputChart', () => {
  it('describes the peak and the incident, and reads a bucket on hover', () => {
    const data = buckets(12, [8, 9])
    const { container } = render(<ThroughputChart data={data} incident={{ at: data[8].at, label: 'Kafka down' }} />)
    const chart = screen.getByRole('img')
    expect(chart).toHaveAccessibleName(expect.stringMatching(/Peak 230\. Kafka down at \d\d:\d\d\.$/))
    expect(container.querySelectorAll('.bar-fail')).toHaveLength(2)
    expect(container.querySelector('.onset')).not.toBeNull()
    expect(screen.getByText('Per 10 minutes, all pipelines')).toBeInTheDocument()

    const cols = container.querySelectorAll('.hover-col')
    fireEvent.mouseEnter(cols[8])
    expect(screen.getByText(/: 180 finished, 40 failed$/)).toBeInTheDocument()
    expect(container.querySelectorAll('.bar-ok')[0].getAttribute('opacity')).toBe('0.55')
    expect(container.querySelectorAll('.bar-ok')[8].getAttribute('opacity')).toBe('1')
    fireEvent.mouseLeave(cols[8])
    expect(screen.getByText('Per 10 minutes, all pipelines')).toBeInTheDocument()
  })

  it('says how long a bar is from the data, and draws hours without a job', () => {
    const hours = Array.from({ length: 24 }, (_, i) => ({ at: iso(NOW + i * 60 * 60_000), completed: i === 3 ? 7 : 0, failed: 0 }))
    const { container, rerender } = render(<ThroughputChart data={hours} incident={null} />)
    expect(screen.getByRole('img')).toHaveAccessibleName('Jobs finished per hour over the last 24 hours. Peak 7.')
    expect(screen.getByText('Per hour, all pipelines')).toBeInTheDocument()
    fireEvent.mouseEnter(container.querySelectorAll('.hover-col')[3])
    const [, from, to] = /(\d\d:\d\d)–(\d\d:\d\d): 7 finished/.exec(container.textContent)!
    expect(from.slice(3)).toBe(to.slice(3))
    expect(from).not.toBe(to)

    for (const data of [hours.map((h) => ({ ...h, completed: 0 })), []]) {
      rerender(<ThroughputChart data={data} incident={null} />)
      expect(container.innerHTML).not.toContain('NaN')
    }
  })

  it('has no incident marker without one, or when it is after the data', () => {
    const data = buckets(6)
    const { container, rerender } = render(<ThroughputChart data={data} incident={null} />)
    expect(screen.getByRole('img')).toHaveAccessibleName('Jobs finished per 10 minutes over the last hour. Peak 150.')
    expect(container.querySelector('.onset')).toBeNull()
    rerender(<ThroughputChart data={data} incident={{ at: iso(NOW + H), label: 'later' }} />)
    expect(container.querySelector('.onset')).toBeNull()
  })
})
