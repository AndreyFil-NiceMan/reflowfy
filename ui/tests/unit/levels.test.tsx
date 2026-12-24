import { act, fireEvent, render, renderHook, screen, waitFor } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { MemoryRouter } from 'react-router-dom'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { markSynced, setLevel, type DataLevel } from '../../src/api/store'
import { JobLogs, KibanaLink, LEVEL_LABEL, NeedsLevel, RangePicker, SyncedAgo, useLevel } from '../../src/components/levels'

afterEach(() => {
  act(() => setLevel('telemetry'))
  vi.useRealTimers()
})

describe('data levels', () => {
  it.each<[DataLevel, boolean, boolean]>([
    ['live', false, false],
    ['history', true, false],
    ['telemetry', true, true],
  ])('%s: history %s, telemetry %s', (level, history, telemetry) => {
    act(() => setLevel(level))
    const { result } = renderHook(() => useLevel())
    expect(result.current).toEqual({ level, history, telemetry })
    expect(LEVEL_LABEL[level]).toBeTruthy()
  })

  it('follows a level change', () => {
    act(() => setLevel('live'))
    const { result } = renderHook(() => useLevel())
    act(() => setLevel('history'))
    expect(result.current.history).toBe(true)
  })
})

describe('SyncedAgo', () => {
  it('says how long ago history synced, only with history', () => {
    vi.useFakeTimers()
    act(() => {
      setLevel('history')
      markSynced()
    })
    const { container } = render(<SyncedAgo />)
    expect(screen.getByText(/synced 1 s ago/)).toBeInTheDocument()
    act(() => vi.advanceTimersByTime(5_000))
    expect(screen.getByText(/synced 5 s ago/)).toBeInTheDocument()
    act(() => setLevel('live'))
    expect(container).toBeEmptyDOMElement()
  })
})

describe('NeedsLevel', () => {
  it('names what to turn on and links to how', () => {
    const { rerender } = render(
      <MemoryRouter>
        <NeedsLevel need="history">Older runs.</NeedsLevel>
      </MemoryRouter>,
    )
    expect(screen.getByText(/Needs analytics \(ClickHouse history\)/)).toBeInTheDocument()
    expect(screen.getByRole('link', { name: 'How to turn it on' })).toHaveAttribute('href', '/settings#data')
    rerender(
      <MemoryRouter>
        <NeedsLevel need="telemetry">Traces.</NeedsLevel>
      </MemoryRouter>,
    )
    expect(screen.getByText(/Needs telemetry \(the collector\)/)).toBeInTheDocument()
  })
})

describe('RangePicker', () => {
  it('offers every range with history, and only a day without', () => {
    act(() => setLevel('history'))
    const onChange = vi.fn()
    render(<RangePicker value="7d" onChange={onChange} label="Window" />)
    const group = screen.getByRole('group', { name: 'Window' })
    expect(group).toBeInTheDocument()
    expect(screen.getByRole('button', { name: '7 days' })).toHaveAttribute('aria-pressed', 'true')
    fireEvent.click(screen.getByRole('button', { name: '30 days' }))
    expect(onChange).toHaveBeenCalledWith('30d')

    act(() => setLevel('live'))
    expect(screen.getByRole('button', { name: '30 days' })).toBeDisabled()
    expect(screen.getByRole('button', { name: '30 days' })).toHaveAttribute('title', expect.stringContaining('ClickHouse'))
    expect(screen.getByRole('button', { name: '24 h' })).toBeEnabled()
    expect(screen.getByRole('button', { name: '24 h' })).not.toHaveAttribute('title')
  })

  it('has a default label', () => {
    render(<RangePicker value="24h" onChange={() => undefined} />)
    expect(screen.getByRole('group', { name: 'Time range' })).toBeInTheDocument()
  })
})

describe('KibanaLink', () => {
  it('is not there until the deployment has said where its logs are', () => {
    render(<KibanaLink filter={{ job_id: 'j1' }} from="2026-12-22T10:00:00Z" to={null} />)
    expect(screen.queryByRole('link')).toBeNull()
  })
})

describe('JobLogs', () => {
  it('says how to name a Kibana when there is none', async () => {
    const user = userEvent.setup()
    render(
      <>
        <JobLogs executionId="e1" jobId="j1" from="2026-12-22T10:00:00Z" to={null} />
        <button>beside</button>
      </>,
    )
    const button = screen.getByRole('button', { name: 'View logs' })
    await user.click(button)
    expect(button).toHaveAttribute('aria-expanded', 'true')
    expect(screen.getByText('KIBANA_URL')).toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: 'beside' }))
    await waitFor(() => expect(screen.queryByText('KIBANA_URL')).toBeNull())
  })
})
