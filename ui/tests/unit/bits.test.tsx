import { act, fireEvent, render, renderHook, screen } from '@testing-library/react'
import type { ReactNode } from 'react'
import { MemoryRouter } from 'react-router-dom'
import { afterEach, describe, expect, it, vi } from 'vitest'
import {
  Capacity,
  CopyText,
  Empty,
  Flap,
  JobFlow,
  ParamTags,
  Skeleton,
  Spark,
  StateBadge,
  stateLabel,
  useLoaded,
  useNow,
  useTicking,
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

describe('state badges', () => {
  it('labels every state', () => {
    render(<StateBadge state="deduplicated" />)
    expect(screen.getByText('Deduplicated')).toHaveAttribute('data-state', 'deduplicated')
    expect(stateLabel('dispatched')).toBe('Dispatched')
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

describe('sparklines', () => {
  it('draws a path through every value', () => {
    const { container, rerender } = render(<Spark values={[0, 5, 10]} width={100} height={20} color="blue" />)
    expect(container.querySelector('path')?.getAttribute('d')).toBe('M0.0,18.0 L50.0,10.0 L100.0,2.0')
    rerender(<Spark values={[3]} />)
    expect(container.querySelector('path')?.getAttribute('d')).toMatch(/^M0\.0,/)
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

describe('a clock for what is drawn to scale', () => {
  afterEach(() => void vi.useRealTimers())
  const clockAt = (time: Date, least: number) => {
    vi.useFakeTimers({ now: time })
    const view = renderHook((ms: number) => useNow(5000, ms), { initialProps: least })
    return { ...view, start: time.getTime(), pass: (ms: number) => act(() => vi.advanceTimersByTime(ms)) }
  }

  it('goes on once it is a pixel off, also while the range is being zoomed', () => {
    const { result, rerender, start, pass } = clockAt(new Date(2026, 5, 10, 12), 30_000)
    pass(20_000)
    expect(result.current).toBe(start)
    // A pixel is a second now: the 20 are seen at once.
    rerender(1000)
    expect(result.current).toBe(start + 20_000)
    for (let i = 1; i <= 4; i++) {
      pass(2000)
      rerender(20_000 - i)
    }
    pass(17_000)
    expect(result.current).toBe(start + 40_000)
  })

  it('goes on at midnight, for the days that are named', () => {
    const { result, pass, start } = clockAt(new Date(2026, 5, 10, 23, 59, 50), 30_000)
    pass(5000)
    expect(result.current).toBe(start)
    pass(5000)
    expect(result.current).toBe(start + 10_000)
  })
})

describe('a clock for words', () => {
  afterEach(() => {
    vi.useRealTimers()
    vi.restoreAllMocks()
  })

  it('stands still between two ticks, for an answer that is new each millisecond', () => {
    vi.useFakeTimers({ toFake: ['setInterval', 'clearInterval'] })
    // As on a real computer: the time goes on from one read to the next.
    let time = 1_800_000_000_000
    vi.spyOn(Date, 'now').mockImplementation(() => (time += 7))
    const { result, rerender } = renderHook(() => useTicking((now) => now))
    const first = result.current
    rerender()
    expect(result.current).toBe(first)
    time += 1000
    act(() => vi.advanceTimersByTime(1000))
    expect(result.current).toBeGreaterThan(first + 1000)
  })

  it('has the right time at once after nobody asked for a while, and after the clock was set back', () => {
    vi.useFakeTimers({ now: 1_800_000_000_000 })
    const read = () => {
      const { result, unmount } = renderHook(() => useTicking((now) => now))
      const now = result.current
      unmount()
      return now
    }
    read()
    for (const by of [3_600_000, -7_200_000]) {
      vi.setSystemTime(Date.now() + by)
      expect(read()).toBe(Date.now())
    }
  })
})
