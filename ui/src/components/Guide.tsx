// The guide: short lessons that point at the real controls. The page stays usable all along, and
// a lesson never starts, retries, pauses or cancels anything itself.
import { useEffect, useRef, useState, type CSSProperties } from 'react'
import { createPortal } from 'react-dom'
import { useLocation, useNavigate } from 'react-router-dom'
import { ArrowLeft, ArrowRight, ChevronRight, CircleCheck, X } from 'lucide-react'
import { useStore } from '../api/store'
import { LESSONS, type Known, type Lesson } from '../lib/guide'
import { Dialog } from './overlays'
import { Button } from '@/components/ui/button'

const PANEL = '[data-slot=sheet-content][data-open]'
/** A dialog or side panel over the page. */
const COVER = `[data-slot=dialog-content][data-open], ${PANEL}`
/** One on its way out: until it is gone, it takes the focus and drops it again. */
const LEAVING = '[data-slot=dialog-content][data-closed], [data-slot=sheet-content][data-closed]'
const GAP = 14
const EDGE = 16
/** How long a page may take to show a step's element before the step says there is none. */
const SETTLE_MS = 1500

interface Box {
  top: number
  left: number
  width: number
  height: number
}

/** Before the first look: something may still be on its way out. */
const NOWHERE = { box: null, late: false, covered: false, leaving: true, panel: null }

/** Follows the element while the page scrolls, loads and resizes. No `name`: there is none to point
 * at, but a panel may still be open, and close. */
function useSpot(name: string | null, key: string) {
  const [spot, setSpot] = useState<{ key: string; box: Box | null; late: boolean; covered: boolean; leaving: boolean; panel: Element | null }>({ key: '', ...NOWHERE })
  useEffect(() => {
    const began = performance.now()
    let scrolled = false
    let last = ''
    let lastPanel: Element | null = null
    let frame = 0
    const look = () => {
      const el = name === null ? null : document.querySelector<HTMLElement>(`[data-guide="${name}"]`)
      if (el && !scrolled) {
        scrolled = true
        el.scrollIntoView({ block: el.offsetHeight > window.innerHeight * 0.6 ? 'start' : 'center' })
      }
      const r = el?.getBoundingClientRect()
      const box = r ? { top: r.top, left: r.left, width: r.width, height: r.height } : null
      const late = name !== null && !box && performance.now() - began > SETTLE_MS
      // A dialog or drawer covers the page: the guide steps aside until it is closed, unless the
      // step is about something in it. Only what is inside a panel can be used while it is open.
      const top = [...document.querySelectorAll(COVER)].at(-1) ?? null
      // With nothing to point at, a side panel holds the card, which says so.
      const inside = el ? top?.contains(el) : top?.matches(PANEL) && (late || name === null)
      const panel = inside ? top : null
      const covered = top !== null && panel === null
      const leaving = document.querySelector(LEAVING) !== null
      const next = JSON.stringify([box, late, covered, leaving])
      if (next !== last || panel !== lastPanel) {
        last = next
        lastPanel = panel
        setSpot({ key, box, late, covered, leaving, panel })
      }
      frame = requestAnimationFrame(look)
    }
    look()
    return () => cancelAnimationFrame(frame)
  }, [name, key])
  return spot.key === key ? spot : { key, ...NOWHERE }
}

/** Beside the element, wherever the card fits; over its corner when the element fills the page. */
function beside(box: Box | null, card: { width: number; height: number }): CSSProperties {
  const w = window.innerWidth
  const h = window.innerHeight
  if (!box) return { right: EDGE * 2, bottom: EDGE * 2 }
  const across = Math.max(EDGE, Math.min(box.left, w - card.width - EDGE))
  const down = Math.max(EDGE, Math.min(box.top, h - card.height - EDGE))
  if (box.top + box.height + GAP + card.height + EDGE <= h) return { top: Math.max(EDGE, box.top + box.height + GAP), left: across }
  if (box.left + box.width + GAP + card.width + EDGE <= w) return { top: down, left: box.left + box.width + GAP }
  if (box.top - GAP - card.height >= EDGE) return { top: box.top - GAP - card.height, left: across }
  if (box.left - GAP - card.width >= EDGE) return { top: down, left: box.left - GAP - card.width }
  return { right: EDGE * 2, bottom: EDGE * 2 }
}

export function GuideLesson({ lesson, onClose, onDone }: { lesson: Lesson; onClose: () => void; onDone: () => void }) {
  const navigate = useNavigate()
  const { pathname, search } = useLocation()
  const executions = useStore((s) => s.executions)
  const pipelines = useStore((s) => s.pipelines)
  const live = useStore((s) => s.source === 'live')
  const [n, setN] = useState(0)
  const card = useRef<HTMLDivElement>(null)
  const heading = useRef<HTMLHeadingElement>(null)
  const [size, setSize] = useState({ width: 340, height: 200 })
  /** The step whose page has been reached: only from there can its task be done, or left. */
  const [reached, setReached] = useState(-1)

  const at = { pathname, search }
  const known: Known = { executions, pipelines, live }
  const step = lesson.steps[n]
  const here = step.on(at)
  const nowhere = !here && step.go(known, at) === null
  const left = !here && !nowhere && reached === n
  const spot = useSpot(here ? step.target : null, `${lesson.id}-${n}-${here}`)

  // Each step opens its own page, once: after that the reader may wander off and come back.
  const opened = useRef(-1)
  const seen = spot.box !== null || spot.late
  const behind = spot.box !== null && spot.covered
  useEffect(() => {
    if (here) {
      setReached(n)
      // A panel left open from before hides what the step points at: open the page without it.
      const to = behind && opened.current !== n ? step.go({ executions, pipelines, live }, { pathname, search }) : null
      if (seen) opened.current = n
      if (to) navigate(to)
      return
    }
    if (reached === n && step.task?.done({ pathname, search })) {
      setN(n + 1)
      return
    }
    if (opened.current === n) return
    const to = step.go({ executions, pipelines, live }, { pathname, search })
    if (to) {
      opened.current = n
      navigate(to)
    }
  }, [here, n, reached, step, behind, seen, pathname, search, executions, pipelines, live, navigate])

  const { panel } = spot
  useEffect(() => {
    heading.current?.focus({ preventScroll: true })
  }, [n, panel])

  const { covered: hidden, leaving } = spot
  // The menu a lesson is picked in and the panel of the step before give the focus back to what
  // opened them, but only once they are gone, so each step asks for it again then. Later (back from
  // behind a dialog) it takes the focus only if nothing has it.
  const settled = useRef(-1)
  useEffect(() => {
    if (hidden || leaving) return
    const at = document.activeElement
    if (at === document.body || (settled.current !== n && !card.current?.contains(at))) heading.current?.focus({ preventScroll: true })
    if (here || nowhere) settled.current = n
  }, [n, here, nowhere, hidden, leaving])

  useEffect(() => {
    const el = card.current
    if (!el) return
    const { width, height } = el.getBoundingClientRect()
    if (width !== size.width || height !== size.height) setSize({ width, height })
  }, [n, hidden, left, nowhere, spot.late, size])

  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      if (e.key === 'Escape' && !document.querySelector(COVER)) onClose()
    }
    window.addEventListener('keydown', onKey)
    return () => window.removeEventListener('keydown', onKey)
  }, [onClose])

  if (hidden) return null

  const lastStep = n === lesson.steps.length - 1
  const absent = nowhere || spot.late
  const back = () => {
    const to = step.go(known, at)
    if (to) navigate(to)
  }

  const shown = (
    <>
      {spot.box && (
        <div
          className="guide-spot"
          aria-hidden="true"
          style={{ top: spot.box.top - 6, left: spot.box.left - 6, width: spot.box.width + 12, height: spot.box.height + 12 }}
        />
      )}
      <div ref={card} className="guide-card" role="dialog" aria-labelledby="guide-step" aria-describedby="guide-text" style={beside(spot.box, size)}>
        <div className="guide-top">
          <span>
            {lesson.title} · {n + 1} of {lesson.steps.length}
          </span>
          <Button variant="ghost" size="icon-sm" aria-label="Close the guide" onClick={onClose}>
            <X />
          </Button>
        </div>
        <h2 id="guide-step" ref={heading} tabIndex={-1}>
          {step.title}
        </h2>
        <div id="guide-text">
          {left ? (
            <p>You have left the page this step is about.</p>
          ) : absent ? (
            <p>{step.missing}</p>
          ) : (
            <>
              <p>{typeof step.text === 'string' ? step.text : step.text(known)}</p>
              {step.task && <p className="guide-task">{step.task.text}</p>}
            </>
          )}
        </div>
        <div className="guide-foot">
          {n > 0 && (
            <Button variant="outline" size="sm" onClick={() => setN(n - 1)}>
              <ArrowLeft /> Back
            </Button>
          )}
          {left ? (
            <Button size="sm" onClick={back}>
              Take me back
            </Button>
          ) : (
            <Button size="sm" variant={step.task && !absent ? 'outline' : 'default'} onClick={() => (lastStep ? onDone() : setN(n + 1))}>
              {lastStep ? 'Finish' : step.task && !absent ? 'Do it for me' : 'Next'}
              {!lastStep && <ArrowRight />}
            </Button>
          )}
        </div>
      </div>
    </>
  )
  return panel ? createPortal(shown, panel) : shown
}

export function GuideMenu({ open, done, onClose, onPick }: { open: boolean; done: string[]; onClose: () => void; onPick: (lesson: Lesson) => void }) {
  return (
    <Dialog open={open} onClose={onClose} title="What do you want to do?" footer={<Button variant="outline" onClick={onClose}>Close</Button>}>
      <p>Each lesson points at the real pages and takes about a minute. It never starts, retries or stops a run for you.</p>
      <ul className="guide-lessons">
        {LESSONS.map((l) => (
          <li key={l.id}>
            <button onClick={() => onPick(l)}>
              <span>
                <strong>{l.title}</strong>
                <span className="dim">{l.about}</span>
              </span>
              {done.includes(l.id) ? (
                <span className="guide-done">
                  <CircleCheck size={15} aria-hidden="true" /> Done
                </span>
              ) : (
                <span className="dim num">{l.steps.length} steps</span>
              )}
              <ChevronRight size={16} className="dim" aria-hidden="true" />
            </button>
          </li>
        ))}
      </ul>
    </Dialog>
  )
}
