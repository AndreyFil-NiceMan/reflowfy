import { act, fireEvent, render, renderHook, screen } from '@testing-library/react'
import type { ReactNode } from 'react'
import { MemoryRouter } from 'react-router-dom'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { EXECUTIONS, PIPELINES } from '../../src/api/mockData'
import {
  Capacity,
  CopyText,
  Empty,
  Flap,
  JobFlow,
  Magnitude,
  MiniPlate,
  ParamTags,
  Plate,
  Remark,
  Skeleton,
  Spark,
  StateBadge,
  stateLabel,
  useLoaded,
  useNow,
} from '../../src/components/bits'
import { Crumbs } from '../../src/components/Crumbs'
import type { Execution } from '../../src/api/types'

const inRouter = (ui: ReactNode) => render(<MemoryRouter>{ui}</MemoryRouter>)
const jobs = (over: Partial<Execution['jobs']> = {}): Execution['jobs'] => ({
  pending: 0,
  dispatched: 0,
  running: 0,
  completed: 0,
  failed: 0,
  deduplicated: 0,
  cancelled: 0,
  ...over,
})

afterEach(() => vi.useRealTimers())

describe('state badges and remarks', () => {
  it('labels every state', () => {
    render(<StateBadge state="deduplicated" />)
    expect(screen.getByText('Deduplicated')).toHaveClass('badge', 'badge-deduplicated')
    expect(stateLabel('dispatched')).toBe('Dispatched')
  })

  it('reads a run as on the board, and flags a running one with failures', () => {
    const states: [Execution['state'], string, string][] = [
      ['running', 'remark-run', 'Running'],
      ['pending', 'remark-idle', 'Planning'],
      ['paused', 'remark-warn', 'Paused'],
      ['completed', 'remark-ok', 'Completed'],
      ['failed', 'remark-fail', 'Failed'],
      ['cancelled', 'remark-idle', 'Cancelled'],
    ]
    for (const [state, cls, label] of states) {
      const { unmount } = render(<Remark e={{ ...EXECUTIONS[0], state, jobs: jobs() }} />)
      expect(screen.getByText(label)).toHaveClass(cls)
      unmount()
    }
    render(<Remark e={{ ...EXECUTIONS[0], state: 'running', jobs: jobs({ failed: 1200 }) }} />)
    expect(screen.getByText('Running · 1,200 failed')).toHaveClass('remark-fail')
  })
})

describe('Flap', () => {
  it('flips only the characters that changed, then settles', () => {
    vi.useFakeTimers()
    const { container, rerender } = render(<Flap value="120" className="big" />)
    expect(container.querySelector('.flap')).toHaveClass('big')
    expect(container.querySelectorAll('.flip')).toHaveLength(0)
    rerender(<Flap value="125" />)
    expect(container.querySelectorAll('.flip')).toHaveLength(1)
    act(() => vi.advanceTimersByTime(400))
    expect(container.querySelectorAll('.flip')).toHaveLength(0)
    rerender(<Flap value="1 25" />)
    expect(screen.getByLabelText('1 25').textContent).toBe('1\u00a025')
  })
})

describe('job flow and capacity', () => {
  it('describes the jobs by state, or says none are planned', () => {
    const { container, rerender } = render(<JobFlow e={{ jobs: jobs({ completed: 3, failed: 1 }), total_jobs: 4, state: 'completed', plan_complete: true }} large />)
    expect(screen.getByRole('img')).toHaveAccessibleName('3 completed, 1 failed')
    expect(container.querySelector('.flow')).toHaveClass('flow-lg')
    expect(container.querySelector('.seg-completed')).toHaveStyle({ width: '75%' })
    rerender(<JobFlow e={{ jobs: jobs(), total_jobs: 0, state: 'running', plan_complete: false }} />)
    expect(screen.getByRole('img')).toHaveAccessibleName('Planning jobs…')
    rerender(<JobFlow e={{ jobs: jobs(), total_jobs: 0, state: 'completed', plan_complete: true }} />)
    expect(screen.getByRole('img')).toHaveAccessibleName('No jobs')
  })

  it('fills to at most 100% and takes a custom label', () => {
    const { container, rerender } = render(<Capacity used={1500} max={1000} />)
    expect(screen.getByRole('meter', { name: 'Jobs in flight' })).toHaveAttribute('aria-valuenow', '1500')
    expect(container.querySelector('.capacity-fill')).toHaveStyle({ width: '100%' })
    expect(screen.getByText('1,500 / 1,000 in flight')).toBeInTheDocument()
    rerender(<Capacity used={1} max={4} label="1 of 4 workers" />)
    expect(screen.getByText('1 of 4 workers')).toBeInTheDocument()
  })
})

describe('magnitudes and sparklines', () => {
  it('grows the dot by order of magnitude, capped', () => {
    const size = (n: number) => {
      const { container, unmount } = render(<Magnitude n={n} color="red" />)
      const w = (container.querySelector('i') as HTMLElement).style.width
      unmount()
      return w
    }
    expect(size(0)).toBe('4px')
    expect(size(-5)).toBe('4px')
    expect(size(1000)).toBe('10px')
    expect(size(1e12)).toBe('18px')
  })

  it('draws a path through every value', () => {
    const { container, rerender } = render(<Spark values={[0, 5, 10]} width={100} height={20} color="blue" />)
    expect(container.querySelector('path')?.getAttribute('d')).toBe('M0.0,18.0 L50.0,10.0 L100.0,2.0')
    rerender(<Spark values={[3]} />)
    expect(container.querySelector('path')?.getAttribute('d')).toMatch(/^M0\.0,/)
  })
})

describe('plates', () => {
  it('give each pipeline its station code and route', () => {
    const push = PIPELINES.find((p) => p.kind === 'push')!
    inRouter(
      <>
        <Plate p={push} />
        <Plate p={PIPELINES[0]} link={false} />
        <MiniPlate name="not_registered" />
      </>,
    )
    expect(screen.getByRole('link', { name: push.name })).toHaveAttribute('href', `/pipelines/${push.name}`)
    expect(document.querySelectorAll('.plate-route .tag')).toHaveLength(1)
    expect(screen.queryByRole('link', { name: PIPELINES[0].name })).not.toBeInTheDocument()
    expect(screen.getByText(PIPELINES[0].name)).toHaveClass('plate-name')
    expect(screen.getByText('NOT')).toHaveClass('mini-plate')
  })
})

describe('CopyText', () => {
  it('copies and shows a check for a moment', async () => {
    vi.useFakeTimers()
    const outer = vi.fn()
    const { container } = render(
      <div onClick={outer}>
        <CopyText text="abc-123" />
      </div>,
    )
    fireEvent.click(screen.getByRole('button', { name: 'Copy abc-123' }))
    expect(navigator.clipboard.writeText).toHaveBeenCalledWith('abc-123')
    expect(outer).not.toHaveBeenCalled()
    await act(async () => {})
    expect(container.querySelector('.lucide-check')).not.toBeNull()
    act(() => vi.advanceTimersByTime(1200))
    expect(container.querySelector('.lucide-check')).toBeNull()
  })

  it('says so when the text could not be copied', async () => {
    vi.mocked(navigator.clipboard.writeText).mockRejectedValueOnce(new Error('denied'))
    const { container } = render(<CopyText text="abc-123" />)
    fireEvent.click(screen.getByRole('button'))
    await act(async () => {})
    expect(screen.getByRole('button', { name: 'Could not copy' })).toBeVisible()
    expect(container.querySelector('.lucide-check')).toBeNull()
  })

  it('shows its children instead of the text', () => {
    render(<CopyText text="x">label</CopyText>)
    expect(screen.getByRole('button')).toHaveTextContent('label')
  })
})

describe('placeholders', () => {
  it('render loading rows, empty states and params', () => {
    const { rerender } = render(<Skeleton />)
    expect(screen.getByLabelText('Loading').children).toHaveLength(4)
    rerender(<Skeleton rows={2} />)
    expect(screen.getByLabelText('Loading').children).toHaveLength(2)

    rerender(<Empty title="Nothing" action={<button>Go</button>}>Try later</Empty>)
    expect(screen.getByRole('heading', { name: 'Nothing' })).toBeInTheDocument()
    expect(screen.getByText('Try later')).toBeInTheDocument()
    rerender(<Empty title="Bare" />)
    expect(screen.queryByText('Try later')).not.toBeInTheDocument()

    rerender(<ParamTags params={{}} />)
    expect(screen.getByText('no params')).toBeInTheDocument()
    rerender(<ParamTags params={{ region: 'eu', limit: 5, tags: ['a'] }} />)
    expect(screen.getByText('eu')).toBeInTheDocument()
    expect(screen.getByText('5')).toBeInTheDocument()
    expect(screen.getByText('["a"]')).toBeInTheDocument()
  })
})

describe('timing hooks', () => {
  it('useLoaded turns true after the delay and again after a new key', () => {
    vi.useFakeTimers()
    const { result, rerender } = renderHook(({ k }) => useLoaded(k, 100), { initialProps: { k: 'a' } })
    expect(result.current).toBe(false)
    act(() => vi.advanceTimersByTime(100))
    expect(result.current).toBe(true)
    rerender({ k: 'b' })
    expect(result.current).toBe(false)
    act(() => vi.advanceTimersByTime(100))
    expect(result.current).toBe(true)
  })

  it('useNow ticks', () => {
    vi.useFakeTimers()
    const { result } = renderHook(() => useNow(500))
    const first = result.current
    act(() => vi.advanceTimersByTime(500))
    expect(result.current).toBeGreaterThan(first)
  })
})

describe('Crumbs', () => {
  it('sets the title and links every crumb but the last into the top bar', () => {
    const slot = document.createElement('div')
    slot.id = 'crumbs-slot'
    document.body.appendChild(slot)
    inRouter(<Crumbs title="Run x" items={[{ label: 'Executions', to: '/executions' }, { label: 'x', to: '/ignored' }]} />)
    expect(document.title).toBe('Run x · Reflowfy')
    expect(screen.getByRole('link', { name: 'Executions' })).toHaveAttribute('href', '/executions')
    expect(screen.getByText('x')).toHaveAttribute('aria-current', 'page')
    slot.remove()
  })

  it('renders nothing without the slot', () => {
    const { container } = inRouter(<Crumbs title="Alone" items={[{ label: 'A' }]} />)
    expect(container).toBeEmptyDOMElement()
    expect(document.title).toBe('Alone · Reflowfy')
  })
})
