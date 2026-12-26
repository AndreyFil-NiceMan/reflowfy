import { createContext, memo, useCallback, useContext, useEffect, useLayoutEffect, useMemo, useRef, useState, useSyncExternalStore, type KeyboardEvent, type PointerEvent, type ReactNode } from 'react'
import { useLocation, useNavigate } from 'react-router-dom'
import { ArrowLeft, CornerDownLeft, GripVertical, Maximize2, Minimize2, Search, X } from 'lucide-react'
import { cn } from 'cn'
import { Button } from '@/components/ui/button'
import { Dialog as DialogRoot, DialogContent, DialogFooter, DialogHeader, DialogTitle } from '@/components/ui/dialog'
import { InputGroup, InputGroupAddon, InputGroupInput } from '@/components/ui/input-group'
import { Kbd } from '@/components/ui/kbd'
import { Sheet, SheetContent, SheetDescription, SheetTitle } from '@/components/ui/sheet'
import { createToastManager, Toaster } from '@/components/ui/toast'
import { useStore } from '../api/store'
import { isIdOf, shortId } from '../lib/format'
import { PAGES } from '../lib/pages'
import { runAddress } from '../lib/runAddress'
import { CopyText } from './bits'

// ---- Toasts --------------------------------------------------------------------------------

type Say = (kind: 'ok' | 'fail', text: ReactNode) => void
const ToastCtx = createContext<Say>(() => {})

export function ToastProvider({ children }: { children: ReactNode }) {
  const [manager] = useState(createToastManager)
  const say = useCallback<Say>(
    (kind, text) => {
      manager.add({ type: kind === 'ok' ? 'success' : 'error', title: text, timeout: kind === 'ok' ? 5000 : 8000 })
    },
    [manager],
  )
  return (
    <ToastCtx.Provider value={say}>
      <Toaster toastManager={manager}>{children}</Toaster>
    </ToastCtx.Provider>
  )
}

export const useToast = () => useContext(ToastCtx)

/** What a dialog held while it was open, kept for the moment it takes to close. */
const Held = memo(
  ({ children }: { open: boolean; children: ReactNode }) => children,
  (_, next) => !next.open,
)

// ---- Dialog ----------------------------------------------------------------------------------

export function Dialog({ open, onClose, title, children, footer }: { open: boolean; onClose: () => void; title: ReactNode; children: ReactNode; footer?: ReactNode }) {
  const popup = useRef<HTMLDivElement>(null)
  // What the choice in it opened may have taken the focus already (a guide's step): it stays there.
  const leaveFocus = () => {
    const at = document.activeElement
    return at === null || at === document.body || popup.current?.contains(at) === true
  }
  return (
    <DialogRoot open={open} onOpenChange={(o) => !o && onClose()}>
      <DialogContent ref={popup} showCloseButton={false} className="sm:max-w-lg" finalFocus={leaveFocus}>
        <Held open={open}>
          <DialogHeader>
            <DialogTitle>{title}</DialogTitle>
          </DialogHeader>
          <div className="grid max-h-[65vh] gap-4 overflow-y-auto p-0.5">{children}</div>
          {footer && <DialogFooter>{footer}</DialogFooter>}
        </Held>
      </DialogContent>
    </DialogRoot>
  )
}

// ---- Drawer (a sheet from the right, as wide as the reader wants it) --------------------------

const DRAWER_KEY = 'reflowfy.drawer'
const DRAWER_WIDTH = 720
// The same limits as the panel's own classes below, which hold it to them whatever width is asked for.
const DRAWER_MIN = 400
const DRAWER_PAGE_STRIP = 64

/** `width` is the one the reader chose, kept as it is while the window is too small for it. */
interface DrawerSize {
  width: number
  expanded: boolean
}

/** What a panel tells the one opened from it, which takes its place at its size. The first one stays
 * in the page, hidden, so it is as it was when the reader goes back to it. */
interface UnderPanel {
  title: ReactNode
  /** False while it closes, and what was opened from it with it. */
  open: boolean
  size: DrawerSize
  setSize: (size: DrawerSize) => void
  setCovered: (covered: boolean) => void
  /** Whether it, or one it was opened from, holds something typed. */
  unsaved: boolean
  /** Closes it and those it was opened from. */
  closeAll: () => void
}
const Under = createContext<UnderPanel | null>(null)

/** What a form tells the panel it is in: whether it holds anything the reader put in. */
const Unsaved = createContext<(typed: boolean) => void>(() => {})

/** For a form in a `Drawer`: while `typed`, the panel asks before it is closed. */
export function useUnsaved(typed: boolean) {
  const tell = useContext(Unsaved)
  useEffect(() => {
    tell(typed)
    return () => tell(false)
  }, [tell, typed])
}

function savedSize(): DrawerSize | null {
  try {
    const { width, expanded } = JSON.parse(localStorage.getItem(DRAWER_KEY) ?? '{}') as Partial<DrawerSize>
    return Number.isFinite(width) ? { width: width!, expanded: expanded === true } : null
  } catch {
    return null
  }
}

function saveSize(size: DrawerSize) {
  try {
    localStorage.setItem(DRAWER_KEY, JSON.stringify(size))
  } catch {
    // No storage: the width lasts as long as this page.
  }
}

function onWindowResize(changed: () => void) {
  window.addEventListener('resize', changed)
  return () => window.removeEventListener('resize', changed)
}

/** The panel at the right. One opened inside another replaces it on the screen: Back, Esc and a
 * `SheetClose` return to the first, while Close and a click beside it close them all. */
export function Drawer({
  open: asked,
  onClose,
  title,
  copy,
  sub,
  actions,
  children,
}: {
  open: boolean
  onClose: () => void
  title: ReactNode
  /** What the button beside the title copies: the whole ID of a title that shows its start. */
  copy?: string
  sub?: ReactNode
  /** Buttons of what is shown, left of the panel's own. */
  actions?: ReactNode
  children: ReactNode
}) {
  const under = useContext(Under)
  const open = asked && under?.open !== false
  const ref = useRef<HTMLDivElement>(null)
  const firstButton = useRef<HTMLButtonElement>(null)
  const own = useState<DrawerSize>(() => savedSize() ?? { width: DRAWER_WIDTH, expanded: false })
  const [size, setSize] = under ? [under.size, under.setSize] : own
  const [covered, setCovered] = useState(false)
  const cover = under?.setCovered
  useLayoutEffect(() => {
    if (!open || !cover) return
    cover(true)
    return () => cover(false)
  }, [open, cover])

  const [unsaved, setUnsaved] = useState(false)
  const closeAll = under ? under.closeAll : onClose
  const anyUnsaved = unsaved || under?.unsaved === true
  /** What the reader asked for, while the question about what they typed is open. */
  const [asking, setAsking] = useState<'back' | 'close' | null>(null)
  const back = () => (unsaved ? setAsking('back') : onClose())
  const close = () => (anyUnsaved ? setAsking('close') : closeAll())

  const [wasOpen, setWasOpen] = useState(open)
  // Closed together with the one that took its place: it does not show again on its way out.
  const [leftCovered, setLeftCovered] = useState(false)
  if (open !== wasOpen) {
    setWasOpen(open)
    setAsking(null)
    setLeftCovered(!open && covered)
    // Another drawer may have been resized since.
    if (open && !under) own[1]((s) => savedSize() ?? s)
  }
  const max = Math.max(DRAWER_MIN, useSyncExternalStore(onWindowResize, () => window.innerWidth) - DRAWER_PAGE_STRIP)
  const clamp = (width: number) => Math.round(Math.min(max, Math.max(DRAWER_MIN, width)))
  const width = size.expanded ? max : clamp(size.width)

  const resize = useCallback((next: DrawerSize) => {
    setSize(next)
    saveSize(next)
  }, [setSize])

  // The width follows the pointer, and is saved when the drag ends. What is in the drawer does not
  // render again: its elements stay the same.
  const drag = useRef<{ fromX: number; fromWidth: number; width: number | null } | null>(null)
  const endDrag = useCallback(() => {
    const dragged = drag.current?.width
    drag.current = null
    ref.current?.removeAttribute('data-resizing')
    if (dragged != null) resize({ width: dragged, expanded: false })
  }, [resize])
  const onPointerDown = (e: PointerEvent<HTMLDivElement>) => {
    if (e.button !== 0) return
    e.currentTarget.setPointerCapture(e.pointerId)
    drag.current = { fromX: e.clientX, fromWidth: width, width: null }
    ref.current!.setAttribute('data-resizing', '')
  }
  const onPointerMove = (e: PointerEvent) => {
    const d = drag.current
    if (!d || (d.width === null && e.clientX === d.fromX)) return
    d.width = clamp(d.fromWidth + d.fromX - e.clientX)
    setSize({ width: d.width, expanded: false })
  }
  const onKeyDown = (e: KeyboardEvent) => {
    const step = e.shiftKey ? 100 : 20
    const to = { ArrowLeft: width + step, ArrowRight: width - step, Home: DRAWER_MIN, End: max }[e.key]
    if (to === undefined) return
    e.preventDefault()
    resize({ width: clamp(to), expanded: false })
  }

  useEffect(() => {
    if (!open) endDrag() // Esc in the middle of a drag
  }, [open, endDrag])
  const wider = size.expanded ? 'Restore panel width' : 'Expand panel'
  return (
    <Sheet open={open} onOpenChange={(o, { reason }) => !o && (reason === 'outside-press' ? close() : back())}>
      <SheetContent
        ref={ref}
        initialFocus={firstButton}
        showCloseButton={false}
        className={cn(
          'gap-0 shadow-2xl data-resizing:select-none data-[side=right]:w-auto data-[side=right]:max-w-[calc(100vw-64px)] data-[side=right]:min-w-[400px] data-[side=right]:sm:max-w-[calc(100vw-64px)]',
          // It takes the other's place at once: sliding in, it would look like a second panel.
          under && 'transition-none data-ending-style:opacity-100 data-starting-style:opacity-100 data-[side=right]:data-ending-style:translate-x-0 data-[side=right]:data-starting-style:translate-x-0',
          (covered || leftCovered) && 'invisible',
        )}
        style={{ width }}
        inPlace={under !== null}
      >
        {/* Not in Held: what was opened from this panel has to hear that it closes. */}
        <Under.Provider value={{ title, open, size, setSize, setCovered, unsaved: anyUnsaved, closeAll }}>
          <Held open={open}>
            <div
              className="group/handle absolute inset-y-0 -left-1.5 z-10 flex w-3 cursor-col-resize touch-none items-center justify-center outline-none after:absolute after:inset-y-0 after:left-1.5 after:w-px hover:after:bg-ring focus-visible:after:w-0.5 focus-visible:after:bg-ring in-data-resizing:after:bg-ring"
              role="separator"
              tabIndex={0}
              aria-label="Resize panel"
              aria-orientation="vertical"
              aria-valuenow={width}
              aria-valuemin={DRAWER_MIN}
              aria-valuemax={max}
              aria-valuetext={`${width} pixels wide`}
              title="Drag to resize, double-click to reset"
              onPointerDown={onPointerDown}
              onPointerMove={onPointerMove}
              onLostPointerCapture={endDrag}
              onDoubleClick={() => resize({ width: DRAWER_WIDTH, expanded: false })}
              onKeyDown={onKeyDown}
            >
              <span className="z-10 flex h-8 w-3.5 items-center justify-center rounded-sm border bg-card text-muted-foreground group-hover/handle:text-foreground">
                <GripVertical size={12} aria-hidden="true" />
              </span>
            </div>
            <div className="flex items-start gap-2 border-b px-6 py-4">
              <div className="min-w-0 flex-1">
                {under && (
                  <Button ref={firstButton} variant="ghost" size="sm" className="mb-1 -ml-2 max-w-full text-muted-foreground" onClick={back}>
                    <ArrowLeft /> <span className="truncate">Back to {under.title}</span>
                  </Button>
                )}
                <div className="flex items-center gap-1.5">
                  <SheetTitle className="text-lg font-semibold">{title}</SheetTitle>
                  {copy && (
                    <CopyText text={copy}>
                      <></>
                    </CopyText>
                  )}
                </div>
                {sub && <SheetDescription render={<div />}>{sub}</SheetDescription>}
              </div>
              {actions}
              <Button variant="ghost" size="icon" onClick={() => resize({ ...size, expanded: !size.expanded })} aria-label={wider} title={wider}>
                {size.expanded ? <Minimize2 /> : <Maximize2 />}
              </Button>
              <Button ref={under ? undefined : firstButton} variant="ghost" size="icon" onClick={close} aria-label="Close">
                <X />
              </Button>
            </div>
            <div className="grid flex-1 grid-cols-[minmax(0,1fr)] content-start gap-5 overflow-y-auto px-6 py-5">
              <Unsaved.Provider value={setUnsaved}>{children}</Unsaved.Provider>
            </div>
          </Held>
        </Under.Provider>
        <Dialog
          open={open && asking !== null}
          onClose={() => setAsking(null)}
          title="Discard what you typed?"
          footer={
            <>
              <Button variant="outline" onClick={() => setAsking(null)}>
                Keep editing
              </Button>
              <Button variant="outline" onClick={asking === 'close' ? closeAll : onClose}>
                Discard
              </Button>
            </>
          }
        >
          <p>This form was not sent. Closing the panel clears it.</p>
        </Dialog>
      </SheetContent>
    </Sheet>
  )
}

// ---- Command palette -------------------------------------------------------------------------

interface Item {
  group: string
  label: string
  sub?: string
  to: string
  /** What it does, when it is not an address. */
  run?: () => void
}

const same = (a: Item, b: Item | null) => a.group === b?.group && a.label === b.label && a.to === b.to

/** A whole execution ID: of a run from the API or a hook, of a schedule's, of the DLQ's. */
const EXECUTION_ID = /^([0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}|sched-[\w.-]+-[0-9a-f]{8}|dlq-[0-9a-f]{12})$/

export function CommandPalette({ open, onClose, onGuide }: { open: boolean; onClose: () => void; onGuide: () => void }) {
  const navigate = useNavigate()
  const at = useLocation()
  const executions = useStore((s) => s.executions)
  const pipelines = useStore((s) => s.pipelines)
  const [q, setQ] = useState('')
  // The item itself, not its place: a run that starts meanwhile moves the others down.
  const [sel, setSel] = useState<Item | null>(null)
  const input = useRef<HTMLInputElement>(null)

  useEffect(() => {
    if (open) {
      setQ('')
      setSel(null)
    }
  }, [open])

  const found = useMemo<Item[]>(() => {
    const pages: Item[] = [
      ...PAGES.map((p) => ({ group: 'Go to', label: p.label, to: p.to })),
      { group: 'Go to', label: 'Guide', to: '', run: onGuide },
    ]
    const runs: Item[] = pipelines.filter((p) => p.run_path !== null).map((p) => ({ group: 'Run', label: `Run ${p.name}`, sub: p.folder, to: `/pipelines/${p.name}/run` }))
    const pipes: Item[] = pipelines.map((p) => ({ group: 'Pipelines', label: p.name, sub: `${p.folder}/`, to: `/pipelines/${p.name}` }))
    const execs: Item[] = executions.slice(0, 40).map((e) => ({
      group: 'Executions',
      label: `${e.pipeline_name} · ${shortId(e.execution_id)}`,
      sub: e.state,
      to: runAddress(at, e.execution_id),
    }))
    const all = [...pages, ...pipes, ...runs, ...execs]
    const id = q.trim()
    const t = id.toLowerCase()
    if (!t) return [...pages, ...execs.slice(0, 5)]
    const byId = executions.filter((e) => isIdOf(e.execution_id.toLowerCase(), t)).map((e) => ({
      group: 'Executions',
      label: `${e.pipeline_name} · ${shortId(e.execution_id)}`,
      sub: e.state,
      to: runAddress(at, e.execution_id),
    }))
    // The list holds the newest runs only; the panel says so when there is no run with this ID.
    if (EXECUTION_ID.test(id) && byId.length === 0) return [{ group: 'Executions', label: `Open execution ${id}`, to: runAddress(at, id) }]
    const named = all.filter((i) => `${i.label} ${i.sub ?? ''}`.toLowerCase().includes(t))
    return [...byId, ...named.filter((i) => !byId.some((x) => same(x, i)))].slice(0, 30)
  }, [q, executions, pipelines, at, onGuide])

  // Newer runs may push the chosen one off the end of the list: it stays, as the last.
  const items = sel && !found.some((i) => same(i, sel)) ? [...found, sel] : found
  if (open && !sel && items.length > 0) setSel(items[0])
  const now = items.findIndex((i) => same(i, sel))
  const move = (by: number) => {
    const to = Math.min(items.length - 1, Math.max(0, now + by))
    if (items.length === 0) return
    setSel(items[to])
    document.getElementById(`opt-${to}`)?.scrollIntoView({ block: 'nearest' })
  }

  const go = (i: Item | undefined) => {
    if (!i) return
    onClose()
    if (i.run) i.run()
    else navigate(i.to)
  }

  let lastGroup = ''
  return (
    <DialogRoot open={open} onOpenChange={(o) => !o && onClose()}>
      {/* Not autoFocus: it takes the focus before the dialog has seen where to give it back. */}
      <DialogContent showCloseButton={false} initialFocus={input} className="top-[14vh] translate-y-0 gap-0 overflow-hidden p-0 sm:max-w-xl">
        <DialogTitle className="sr-only">Search</DialogTitle>
        <div className="border-b p-2">
          <InputGroup className="h-9 border-0! bg-transparent ring-0! dark:bg-transparent">
            <InputGroupAddon>
              <Search aria-hidden="true" />
            </InputGroupAddon>
            <InputGroupInput
              ref={input}
              value={q}
              placeholder="Pipeline, execution ID or page"
              aria-label="Search pipelines, executions and pages"
              aria-controls="palette-list"
              aria-activedescendant={now >= 0 ? `opt-${now}` : undefined}
              role="combobox"
              aria-expanded="true"
              onChange={(e) => {
                setQ(e.target.value)
                setSel(null)
              }}
              onKeyDown={(e) => {
                if (e.key === 'ArrowDown') {
                  e.preventDefault()
                  move(1)
                } else if (e.key === 'ArrowUp') {
                  e.preventDefault()
                  move(-1)
                } else if (e.key === 'Enter') {
                  e.preventDefault()
                  go(items[now])
                }
              }}
            />
            <InputGroupAddon align="inline-end">
              <Kbd>Esc</Kbd>
            </InputGroupAddon>
          </InputGroup>
        </div>
        <ul id="palette-list" role="listbox" aria-label="Results" className="max-h-[50vh] overflow-y-auto p-1">
          {items.length === 0 && <li className="p-4 text-muted-foreground">Nothing matches “{q}”. Try a pipeline name or the start of an execution ID. Only recent runs are searched: for an older one, paste its whole ID.</li>}
          {items.map((i, n) => {
            const head =
              i.group !== lastGroup ? (
                <li className="px-2 pt-3 pb-1 text-xs font-medium text-muted-foreground" role="presentation" key={`g-${i.group}-${n}`}>
                  {i.group}
                </li>
              ) : null
            lastGroup = i.group
            return [
              head,
              <li
                key={`${i.group}-${i.label}-${i.to}`}
                id={`opt-${n}`}
                role="option"
                aria-selected={n === now}
                className={cn('flex cursor-pointer scroll-mt-9 items-center gap-2 rounded-md px-2 py-1.5', n === now && 'bg-accent')}
                // Not onMouseEnter, which also comes when the list moves under a pointer at rest.
                onMouseMove={() => setSel(i)}
                onClick={() => go(i)}
              >
                <span>{i.label}</span>
                {i.sub && <span className="ml-auto text-xs text-muted-foreground">{i.sub}</span>}
              </li>,
            ]
          })}
        </ul>
        <div className="flex gap-4 border-t bg-muted/50 px-3 py-2 text-xs text-muted-foreground">
          <span className="flex items-center gap-1">
            <Kbd>↑</Kbd> <Kbd>↓</Kbd> move
          </span>
          <span className="flex items-center gap-1">
            <Kbd>
              <CornerDownLeft />
            </Kbd>{' '}
            open
          </span>
        </div>
      </DialogContent>
    </DialogRoot>
  )
}
