import { createContext, memo, useCallback, useContext, useEffect, useMemo, useRef, useState, useSyncExternalStore, type KeyboardEvent, type PointerEvent, type ReactNode, type RefObject } from 'react'
import { useBeforeUnload, useBlocker, useLocation, useNavigate, type Blocker, type Location } from 'react-router-dom'
import { CornerDownLeft, GripVertical, Maximize2, Minimize2, Search, X } from 'lucide-react'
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
      // One with a link stays until it is closed or its link is followed: for a run that was just started
      // it is the only way there.
      const lasting = typeof text !== 'string'
      const id = manager.add({
        type: kind === 'ok' ? 'success' : 'error',
        title: lasting ? <span onClick={(e) => (e.target as Element).closest('a') && manager.close(id)}>{text}</span> : text,
        timeout: lasting ? 0 : kind === 'ok' ? 5000 : 8000,
      })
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

/** After an action, which may have disabled or taken away the button that had the focus (Cancel, of a
 * run now cancelled): nothing has it then, or Base UI gives it to what had it before, such as the
 * run's row in the list behind. The panel on top takes it, unless a dialog is over that. */
export function keepInPanel() {
  // Once the page is drawn, and a dialog on its way out has given the focus back.
  requestAnimationFrame(() => {
    const top = [...document.querySelectorAll<HTMLElement>('[data-slot=dialog-content][data-open], [data-slot=sheet-content][data-open]')].at(-1)
    const at = document.activeElement
    if (!top?.matches('[data-slot=sheet-content]') || top.contains(at)) return
    // A menu or list opened from the panel comes after it in the page.
    if (at === document.body || at!.compareDocumentPosition(top) & Node.DOCUMENT_POSITION_FOLLOWING) top.focus()
  })
}

// ---- Dialog ----------------------------------------------------------------------------------

export function Dialog({ open, onClose, title, children, footer }: { open: boolean; onClose: () => void; title: ReactNode; children: ReactNode; footer?: ReactNode }) {
  const popup = useRef<HTMLDivElement>(null)
  // What the choice in it opened may have taken the focus already (a guide's step): it stays there.
  const leaveFocus = () => {
    const at = document.activeElement
    if (at !== null && at !== document.body && !popup.current?.contains(at)) return false
    keepInPanel()
    return true
  }
  return (
    <DialogRoot open={open} onOpenChange={(o) => !o && onClose()}>
      {/* Last in the page, so over a panel that opened after the one it asks for. */}
      <DialogContent ref={popup} container={document.body} showCloseButton={false} className="max-w-lg" finalFocus={leaveFocus}>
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
/** What stays in sight of a panel under another: its step numbers. */
const PANEL_EDGE = 80

/** `width` is the one the reader chose, kept as it is while the window is too small for it. Null, for
 * a panel over another: as wide as leaves the edge of that one in sight. */
interface DrawerSize {
  width: number | null
  expanded: boolean
}

/** The width of the panel this one was opened from; null: opened from the page. */
const Under = createContext<number | null>(null)

/** What a form tells the panel it is in, while it holds anything the reader put in: whether that was
 * sent. Null: it holds nothing. */
type Typed = RefObject<boolean> | null
const Unsaved = createContext<(typed: Typed) => void>(() => {})

/** For a form in a `Drawer`: while `typed`, the panel asks before it is closed or its page is left.
 * Returns what the form calls once it was sent: from then on nothing is asked, also when the form
 * closes before React has drawn that. */
export function useUnsaved(typed: boolean): () => void {
  const tell = useContext(Unsaved)
  const sent = useRef(false)
  useEffect(() => {
    tell(typed ? sent : null)
    return () => tell(null)
  }, [tell, typed])
  return useCallback(() => {
    sent.current = true
  }, [])
}

type Stopped = Extract<Blocker, { state: 'blocked' }>

const runOf = (at: { search: string }) => new URLSearchParams(at.search).get('run')

/** In a panel whose form holds something typed: stops the way to where that form is not, unless
 * it is `over`, and hands `onStop` how to go on with it, or null when there is nothing to go on with
 * any more. `ofRun`: the form is one of the open run's, and goes with it. Rendered only then: the
 * router asks one blocker, the last that was added. */
function StopLeaving({ ofRun, over, onStop }: { ofRun: boolean; over: () => boolean; onStop: (stopped: Stopped | null) => void }) {
  const drawn = useLocation()
  const leaves = (from: Location, to: Location) => to.pathname !== from.pathname || (ofRun && runOf(to) !== runOf(from))
  const blocker = useBlocker(
    ({ currentLocation: at, nextLocation: to }) =>
      // Signing out, or being signed out, is not held up. The router is at the next address before
      // React has drawn it: the form is left by then.
      !over() && to.pathname !== '/sign-in' && leaves(at, to) && !leaves(drawn, at),
  )
  useEffect(() => {
    if (blocker.state !== 'blocked') return
    onStop(blocker)
    return () => onStop(null)
  }, [blocker, onStop])
  // Asked already: a page whose code the server no longer has loads the console again.
  useBeforeUnload((e) => blocker.state !== 'proceeding' && !over() && e.preventDefault())
  return null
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

export function Drawer({
  open,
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
  // Opened from another panel: narrower, so that one's edge stays in sight. Each has a width of its
  // own: resizing the one on top does not move the one under it.
  const under = useContext(Under)
  const beside = under === null ? DRAWER_WIDTH : under - PANEL_EDGE
  const ref = useRef<HTMLDivElement>(null)
  const closeButton = useRef<HTMLButtonElement>(null)
  const usual: DrawerSize = { width: under === null ? DRAWER_WIDTH : null, expanded: false }
  const [size, setSize] = useState<DrawerSize>(() => (under === null ? savedSize() : null) ?? usual)

  const [unsaved, setUnsaved] = useState<Typed>(null)
  /** What the reader is asked about: closing the panel, or the way to another page. */
  const [asking, setAsking] = useState<'close' | Stopped | null>(null)
  const discarded = useRef(false)
  /** Nothing is lost any more: the reader said so, or it was sent. */
  const over = () => discarded.current || unsaved?.current !== false
  const leave = () => (!over() ? setAsking('close') : onClose())
  const keep = () => (asking === 'close' ? setAsking(null) : asking?.reset())
  const discard = () => {
    if (asking !== 'close') return asking?.proceed()
    // Closing may go to another address: that is not asked about again.
    discarded.current = true
    onClose()
    discarded.current = false
  }

  const [wasOpen, setWasOpen] = useState(open)
  if (open !== wasOpen) {
    setWasOpen(open)
    setAsking(null)
    // Another drawer may have been resized since. One over another never opens covering it.
    if (open) setSize((s) => (under === null ? (savedSize() ?? s) : s.width !== null && s.width < beside ? { ...s, expanded: false } : usual))
  }
  // The first one stays wide enough for its edge to show beside the narrowest one over it.
  const min = under === null ? DRAWER_MIN + PANEL_EDGE : DRAWER_MIN
  const max = Math.max(min, useSyncExternalStore(onWindowResize, () => window.innerWidth) - DRAWER_PAGE_STRIP)
  const clamp = (width: number) => Math.round(Math.min(max, Math.max(min, width)))
  const width = size.expanded ? max : clamp(size.width ?? beside)

  const resize = useCallback((next: DrawerSize) => {
    setSize(next)
    if (under === null) saveSize(next)
  }, [under])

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
    const to = { ArrowLeft: width + step, ArrowRight: width - step, Home: min, End: max }[e.key]
    if (to === undefined) return
    e.preventDefault()
    resize({ width: clamp(to), expanded: false })
  }

  useEffect(() => {
    if (!open) endDrag() // Esc in the middle of a drag
  }, [open, endDrag])
  const wider = size.expanded ? 'Restore panel width' : 'Expand panel'
  return (
    <Sheet open={open} onOpenChange={(o) => !o && leave()}>
      <SheetContent
        ref={ref}
        initialFocus={closeButton}
        showCloseButton={false}
        className="gap-0 shadow-2xl data-resizing:select-none data-[side=right]:w-auto data-[side=right]:max-w-[calc(100vw-64px)] data-[side=right]:min-w-[400px]"
        style={{ width }}
        onTop={under !== null}
      >
        <Held open={open}>
          <div
            className="group/handle absolute inset-y-0 -left-1.5 z-10 flex w-3 cursor-col-resize touch-none items-center justify-center outline-none after:absolute after:inset-y-0 after:left-1.5 after:w-px hover:after:bg-ring focus-visible:after:w-0.5 focus-visible:after:bg-ring in-data-resizing:after:bg-ring"
            role="separator"
            tabIndex={0}
            aria-label="Resize panel"
            aria-orientation="vertical"
            aria-valuenow={width}
            aria-valuemin={min}
            aria-valuemax={max}
            aria-valuetext={`${width} pixels wide`}
            title="Drag to resize, double-click to reset"
            onPointerDown={onPointerDown}
            onPointerMove={onPointerMove}
            onLostPointerCapture={endDrag}
            onDoubleClick={() => resize(usual)}
            onKeyDown={onKeyDown}
          >
            <span className="z-10 flex h-8 w-3.5 items-center justify-center rounded-sm border bg-card text-muted-foreground group-hover/handle:text-foreground">
              <GripVertical size={12} aria-hidden="true" />
            </span>
          </div>
          <div className="flex items-start gap-2 border-b px-6 py-4">
            <div className="mr-auto min-w-0">
              <div className="flex items-center gap-1.5">
                <SheetTitle className="text-lg font-semibold wrap-anywhere">{title}</SheetTitle>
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
            <Button ref={closeButton} variant="ghost" size="icon" onClick={leave} aria-label="Close">
              <X />
            </Button>
          </div>
          <div className="@container/drawer grid flex-1 grid-cols-[minmax(0,1fr)] content-start gap-5 overflow-y-auto px-6 py-5">
            <Under.Provider value={width}>
              <Unsaved.Provider value={setUnsaved}>{children}</Unsaved.Provider>
            </Under.Provider>
          </div>
        </Held>
        {/* A form over another panel is always one of a run's. */}
        {open && unsaved && <StopLeaving ofRun={under !== null} over={over} onStop={setAsking} />}
        <Dialog
          open={open && asking !== null}
          onClose={keep}
          title="Discard what you typed?"
          footer={
            <>
              <Button variant="outline" onClick={keep}>
                Keep editing
              </Button>
              <Button variant="outline" onClick={discard}>
                Discard
              </Button>
            </>
          }
        >
          <p>This form was not sent. Leaving it clears it.</p>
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

interface PaletteProps {
  open: boolean
  onClose: () => void
  onGuide: () => void
  /** It is about to open a page. */
  onLeave: () => void
}

export function CommandPalette(props: PaletteProps) {
  const input = useRef<HTMLInputElement>(null)
  return (
    <DialogRoot open={props.open} onOpenChange={(o) => !o && props.onClose()}>
      {/* Not autoFocus: it takes the focus before the dialog has seen where to give it back. */}
      <DialogContent showCloseButton={false} initialFocus={input} className="top-[14vh] translate-y-0 gap-0 overflow-hidden p-0 max-w-xl">
        <PaletteSearch {...props} input={input} />
      </DialogContent>
    </DialogRoot>
  )
}

/** What the palette holds. The dialog has it in the page only while it is open, so a closed one
 * neither follows the runs nor searches them. */
function PaletteSearch({ open, onClose, onGuide, onLeave, input }: PaletteProps & { input: RefObject<HTMLInputElement | null> }) {
  const navigate = useNavigate()
  const at = useLocation()
  const executions = useStore((s) => s.executions)
  const pipelines = useStore((s) => s.pipelines)
  const [q, setQ] = useState('')
  // The item itself, not its place: a run that starts meanwhile moves the others down.
  const [sel, setSel] = useState<Item | null>(null)

  // Opened again while it was still closing.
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
    if (i.run) return i.run()
    onLeave()
    navigate(i.to)
  }

  let lastGroup = ''
  return (
    <>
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
    </>
  )
}
