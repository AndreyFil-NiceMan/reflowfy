import { useLayoutEffect, useRef } from 'react'

/** How wide each part of a bar is, in fractions of its track, in the order they are drawn. */
type Widths = Record<string, number>
type Place = { from: number; to: number }

/** Where the parts are, one after another. Together wider than the track, they shrink to fit it, as
 * the bar's flex row does. Each goes on under half of the next one, which is drawn over it: moving
 * parts end between two pixels, where the track would show through. */
function places(widths: number[]): Place[] {
  const sum = Math.max(1, widths.reduce((a, b) => a + b, 0))
  let from = 0
  return widths.map((w, i) => {
    const place = { from, to: from + (w + (widths[i + 1] ?? 0) / 2) / sum }
    from += w / sum
    return place
  })
}

const same = (a: number, b: number) => Math.abs(a - b) < 1e-9

/** Moves the parts of a bar (the element of the ref, whose children they are) from where they were to
 * where they are now. They have their new width at once, and only a transform brings them there: a
 * `width` that moves lays out the page at each frame. At rest there is no transform, so the browser
 * draws whole pixels. A part that is new is as wide as it is from the start. */
export function useBarMoves<T extends HTMLElement>(widths: Widths) {
  const bar = useRef<T>(null)
  const last = useRef<{ from: Widths; to: Widths; moves: Animation[] } | null>(null)
  useLayoutEffect(() => {
    const was = last.current
    const parts = Object.keys(widths)
    if (was && parts.length === Object.keys(was.to).length && parts.every((p) => was.to[p] === widths[p])) return
    // Changed while it moves: it goes on from where it is.
    const done = was?.moves[0]?.effect?.getComputedTiming().progress ?? 1
    was?.moves.forEach((m) => m.cancel())
    const from: Widths = {}
    for (const p of parts) from[p] = was && p in was.to ? was.from[p] + (was.to[p] - was.from[p]) * done : widths[p]
    const moves: Animation[] = []
    last.current = { from, to: widths, moves }
    if (!was || window.matchMedia('(prefers-reduced-motion: reduce)').matches) return

    const start = places(parts.map((p) => from[p]))
    const end = places(parts.map((p) => widths[p]))
    parts.forEach((p, i) => {
      const [a, b] = [start[i], end[i]]
      if (!widths[p] || (same(a.from, b.from) && same(a.to, b.to))) return
      const wide = (end[i + 1]?.from ?? b.to) - b.from
      const at = (x: Place) => ({ transform: `translateX(${((x.from - b.from) / wide) * 100}%) scaleX(${(x.to - x.from) / wide})` })
      // As `--ease`, which an animation started here cannot read.
      moves.push(bar.current!.children[i].animate([at(a), at(b)], { duration: 500, easing: 'cubic-bezier(0.16, 1, 0.3, 1)' }))
    })
  })
  return bar
}
