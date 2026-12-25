import { createContext, memo, useCallback, useContext, useEffect, useMemo, useRef, useState, useSyncExternalStore, type KeyboardEvent, type PointerEvent, type ReactNode } from 'react'
import { useLocation, useNavigate } from 'react-router-dom'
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
/** What stays in sight of a panel under another: its step numbers. */
const PANEL_EDGE = 80
/** How many panels a new one opens over. */
const PanelDepth = createContext(0)

/** `width` is the one the reader chose, kept as it is while the window is too small for it. */
interface DrawerSize {
  width: number
  expanded: boolean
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
  // Opened from another panel: narrower, so the edge of each one behind it stays in sight.
  const depth = useContext(PanelDepth)
  const inset = depth * PANEL_EDGE
  const ref = useRef<HTMLDivElement>(null)
  const closeButton = useRef<HTMLButtonElement>(null)
  const [size, setSize] = useState<DrawerSize>(() => savedSize() ?? { width: DRAWER_WIDTH, expanded: false })
  const [wasOpen, setWasOpen] = useState(open)
  if (open !== wasOpen) {
    setWasOpen(open)
    // Another drawer may have been resized since.
    if (open) setSize((s) => savedSize() ?? s)
  }
  const max = Math.max(DRAWER_MIN, useSyncExternalStore(onWindowResize, () => window.innerWidth) - DRAWER_PAGE_STRIP)
  const clamp = (width: number) => Math.round(Math.min(max, Math.max(DRAWER_MIN, width)))
  const width = size.expanded ? max : clamp(size.width)

  const resize = useCallback((next: DrawerSize) => {
    setSize(next)
    saveSize(next)
  }, [])

  // While the edge is dragged the width goes straight to the element, so nothing in the drawer
  // renders again; it becomes state when the drag ends.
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
    ref.current!.style.width = `${d.width - inset}px`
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
    <Sheet open={open} onOpenChange={(o) => !o && onClose()}>
      <SheetContent
        ref={ref}
        initialFocus={closeButton}
        showCloseButton={false}
        className="gap-0 shadow-2xl data-resizing:select-none data-[side=right]:w-auto data-[side=right]:max-w-[calc(100vw-64px)] data-[side=right]:min-w-[400px] data-[side=right]:sm:max-w-[calc(100vw-64px)]"
        style={{ width: size.expanded ? `calc(100vw - ${DRAWER_PAGE_STRIP + inset}px)` : size.width - inset }}
        onTop={depth > 0}
      >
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
            <div className="mr-auto min-w-0">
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
            <Button ref={closeButton} variant="ghost" size="icon" onClick={onClose} aria-label="Close">
              <X />
            </Button>
          </div>
          <div className="grid flex-1 grid-cols-[minmax(0,1fr)] content-start gap-5 overflow-y-auto px-6 py-5">
            <PanelDepth.Provider value={depth + 1}>{children}</PanelDepth.Provider>
          </div>
        </Held>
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
}

export function CommandPalette({ open, onClose }: { open: boolean; onClose: () => void }) {
  const navigate = useNavigate()
  const at = useLocation()
  const executions = useStore((s) => s.executions)
  const pipelines = useStore((s) => s.pipelines)
  const [q, setQ] = useState('')
  const [sel, setSel] = useState(0)

  useEffect(() => {
    if (open) {
      setQ('')
      setSel(0)
    }
  }, [open])

  const items = useMemo<Item[]>(() => {
    const pages: Item[] = [
      { group: 'Go to', label: 'Overview', to: '/' },
      { group: 'Go to', label: 'Executions', to: '/executions' },
      { group: 'Go to', label: 'Pipelines', to: '/pipelines' },
      { group: 'Go to', label: 'Schedules', to: '/schedules' },
      { group: 'Go to', label: 'DLQ', to: '/dlq' },
      { group: 'Go to', label: 'Settings', to: '/settings' },
    ]
    const runs: Item[] = pipelines.map((p) => ({ group: 'Run', label: `Run ${p.name}`, sub: p.folder, to: `/pipelines/${p.name}/run` }))
    const pipes: Item[] = pipelines.map((p) => ({ group: 'Pipelines', label: p.name, sub: `${p.folder}/`, to: `/pipelines/${p.name}` }))
    const execs: Item[] = executions.slice(0, 40).map((e) => ({
      group: 'Executions',
      label: `${e.pipeline_name} · ${shortId(e.execution_id)}`,
      sub: e.state,
      to: runAddress(at, e.execution_id),
    }))
    const all = [...pages, ...pipes, ...runs, ...execs]
    const t = q.trim().toLowerCase()
    if (!t) return [...pages, ...execs.slice(0, 5)]
    const byId = executions.filter((e) => isIdOf(e.execution_id, t)).map((e) => ({
      group: 'Executions',
      label: `${e.pipeline_name} · ${shortId(e.execution_id)}`,
      sub: e.state,
      to: runAddress(at, e.execution_id),
    }))
    const found = all.filter((i) => `${i.label} ${i.sub ?? ''}`.toLowerCase().includes(t))
    const seen = new Set<string>()
    return [...byId, ...found].filter((i) => (seen.has(i.to + i.label) ? false : (seen.add(i.to + i.label), true))).slice(0, 30)
  }, [q, executions, pipelines, at])

  const go = (i: Item | undefined) => {
    if (!i) return
    onClose()
    navigate(i.to)
  }

  let lastGroup = ''
  return (
    <DialogRoot open={open} onOpenChange={(o) => !o && onClose()}>
      <DialogContent showCloseButton={false} className="top-[14vh] translate-y-0 gap-0 overflow-hidden p-0 sm:max-w-xl">
        <DialogTitle className="sr-only">Search</DialogTitle>
        <div className="border-b p-2">
          <InputGroup className="h-9 border-0! bg-transparent ring-0! dark:bg-transparent">
            <InputGroupAddon>
              <Search aria-hidden="true" />
            </InputGroupAddon>
            <InputGroupInput
              autoFocus
              value={q}
              placeholder="Pipeline, execution ID or page"
              aria-label="Search pipelines, executions and pages"
              aria-controls="palette-list"
              aria-activedescendant={items[sel] ? `opt-${sel}` : undefined}
              role="combobox"
              aria-expanded="true"
              onChange={(e) => {
                setQ(e.target.value)
                setSel(0)
              }}
              onKeyDown={(e) => {
                if (e.key === 'ArrowDown') {
                  e.preventDefault()
                  setSel((s) => Math.min(items.length - 1, s + 1))
                } else if (e.key === 'ArrowUp') {
                  e.preventDefault()
                  setSel((s) => Math.max(0, s - 1))
                } else if (e.key === 'Enter') {
                  e.preventDefault()
                  go(items[sel])
                }
              }}
            />
            <InputGroupAddon align="inline-end">
              <Kbd>Esc</Kbd>
            </InputGroupAddon>
          </InputGroup>
        </div>
        <ul id="palette-list" role="listbox" aria-label="Results" className="max-h-[50vh] overflow-y-auto p-1">
          {items.length === 0 && <li className="p-4 text-muted-foreground">Nothing matches “{q}”. Try a pipeline name or the first characters of an execution ID.</li>}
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
                key={`${i.to}-${i.label}`}
                id={`opt-${n}`}
                role="option"
                aria-selected={n === sel}
                className={cn('flex cursor-pointer items-center gap-2 rounded-md px-2 py-1.5', n === sel && 'bg-accent')}
                onMouseEnter={() => setSel(n)}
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
