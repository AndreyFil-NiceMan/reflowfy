import { StrictMode } from 'react'
import { render } from '@testing-library/react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { useBarMoves } from '../../src/lib/barMoves'

/** What was set to move since last asked: the part, where from and where to. */
let moved: { part: string; at: string[]; cancelled: boolean }[]
let progress: number | null

function Bar(widths: Record<string, number>) {
  const bar = useBarMoves<HTMLDivElement>(widths)
  return (
    <div ref={bar}>
      {Object.keys(widths).map((p) => <i key={p} className={p} />)}
    </div>
  )
}
const now = () => moved.splice(0).map((m) => [m.part, ...m.at])

beforeEach(() => {
  moved = []
  progress = null
  vi.spyOn(HTMLElement.prototype, 'animate').mockImplementation(function (this: HTMLElement, frames) {
    const move = { part: this.className, at: (frames as Keyframe[]).map((f) => String(f.transform)), cancelled: false }
    moved.push(move)
    return { cancel: () => (move.cancelled = true), effect: { getComputedTiming: () => ({ progress }) } } as unknown as Animation
  })
})
afterEach(() => vi.restoreAllMocks())

describe('the parts of a bar', () => {
  it('stay where they are drawn first and while nothing changes', () => {
    const { rerender } = render(<Bar ok={0.5} fail={0.25} />, { wrapper: StrictMode })
    rerender(<Bar ok={0.5} fail={0.25} />)
    expect(now()).toEqual([])
  })

  it('come from where they were, each under the next so that no track shows between them', () => {
    const { rerender } = render(<Bar ok={0.25} run={0.5} />, { wrapper: StrictMode })
    rerender(<Bar ok={0.5} run={0.25} />)
    expect(now()).toEqual([
      ['ok', 'translateX(0%) scaleX(0.5)', 'translateX(0%) scaleX(0.625)'],
      ['run', 'translateX(-25%) scaleX(0.5)', 'translateX(0%) scaleX(0.25)'],
    ])
  })

  it('are never scaled up, however narrow they end', () => {
    const { rerender } = render(<Bar ok={0.3} run={0.7} />)
    rerender(<Bar ok={0.999} run={0.001} />)
    rerender(<Bar ok={1} run={0} />)
    for (const [, ...at] of now()) for (const t of at) expect(Number(/scaleX\((.*)\)/.exec(t)![1])).toBeLessThanOrEqual(1)
  })

  it('that did not move are left alone, in whole pixels', () => {
    const { rerender } = render(<Bar ok={0.25} run={0.5} fail={0.25} />)
    rerender(<Bar ok={0.5} run={0.25} fail={0.25} />)
    expect(now().map(([part]) => part)).toEqual(['ok', 'run'])
  })

  it('go on from where they are when they change on the way', () => {
    const { rerender } = render(<Bar ok={0} />)
    rerender(<Bar ok={0.5} />)
    const first = moved[0]
    progress = 0.5
    rerender(<Bar ok={1} />)
    expect(first.cancelled).toBe(true)
    expect(now().at(-1)).toEqual(['ok', 'translateX(0%) scaleX(0.25)', 'translateX(0%) scaleX(1)'])
  })

  it('shrink to fit when a new one takes its place at once, and close up when one is gone', () => {
    const { rerender } = render(<Bar ok={1} />)
    rerender(<Bar ok={0.5} fail={0.5} />)
    expect(now()[1]).toEqual(['fail', `translateX(${(1 / 1.5 - 0.5) * 100}%) scaleX(${1 - 1 / 1.5})`, 'translateX(0%) scaleX(0.5)'])
    rerender(<Bar fail={0.5} />)
    expect(now()).toEqual([])
  })

  it('jump for a reader who wants less motion', () => {
    vi.spyOn(window, 'matchMedia').mockReturnValue({ matches: true } as MediaQueryList)
    const { rerender } = render(<Bar ok={0.25} />)
    rerender(<Bar ok={0.5} />)
    expect(now()).toEqual([])
  })
})
