import { createContext, useCallback, useContext, useEffect, useMemo, useRef, useState, useSyncExternalStore, type KeyboardEvent, type MouseEvent, type PointerEvent, type ReactNode, type RefObject } from 'react'
import { useNavigate } from 'react-router-dom'
import { CircleAlert, CircleCheck, CornerDownLeft, GripVertical, Maximize2, Minimize2, Search, X } from 'lucide-react'
import { useStore } from '../api/store'
import { shortId } from '../lib/format'
import { CopyText } from './bits'

// ---- Toasts --------------------------------------------------------------------------------

interface Toast {
  id: number
  kind: 'ok' | 'fail'
  text: ReactNode
}

const ToastCtx = createContext<(kind: Toast['kind'], text: ReactNode) => void>(() => {})

export function ToastProvider({ children }: { children: ReactNode }) {
  const [toasts, setToasts] = useState<Toast[]>([])
  const push = useCallback((kind: Toast['kind'], text: ReactNode) => {
    const id = Date.now() + Math.random()
    setToasts((t) => [...t.slice(-2), { id, kind, text }])
    window.setTimeout(() => setToasts((t) => t.filter((x) => x.id !== id)), kind === 'fail' ? 8000 : 5000)
  }, [])
  return (
    <ToastCtx.Provider value={push}>
      {children}
      <div className="toasts" role="status" aria-live="polite">
        {toasts.map((t) => (
          <div key={t.id} className={`toast toast-${t.kind}`}>
            {t.kind === 'ok' ? <CircleCheck size={16} /> : <CircleAlert size={16} />}
            <div>{t.text}</div>
            <button className="x" aria-label="Dismiss" onClick={() => setToasts((x) => x.filter((y) => y.id !== t.id))}>
              <X size={14} />
            </button>
          </div>
        ))}
      </div>
    </ToastCtx.Provider>
  )
}

export const useToast = () => useContext(ToastCtx)

// ---- Dialog (a native <dialog>, so focus is trapped and Esc closes) -------------------------

/** Close on a click beside the dialog. A press that began inside it is not one: selecting text in
 * a field and letting go outside gives a click on the backdrop too. */
function useBackdrop(ref: RefObject<HTMLDialogElement | null>, onClose: () => void) {
  const pressed = useRef(false)
  return {
    onMouseDown: (e: MouseEvent) => {
      pressed.current = e.target === ref.current
    },
    onClick: (e: MouseEvent) => {
      if (pressed.current && e.target === ref.current) onClose()
      pressed.current = false
    },
  }
}

export function Dialog({
  open,
  onClose,
  title,
  children,
  footer,
  className = 'dialog',
  labelledBy,
}: {
  open: boolean
  onClose: () => void
  title?: ReactNode
  children: ReactNode
  footer?: ReactNode
  className?: string
  labelledBy?: string
}) {
  const ref = useRef<HTMLDialogElement>(null)
  useEffect(() => {
    const d = ref.current
    if (!d) return
    if (open && !d.open) d.showModal()
    if (!open && d.open) d.close()
  }, [open])
  const backdrop = useBackdrop(ref, onClose)
  const id = labelledBy ?? 'dlg-title'
  return (
    <dialog
      ref={ref}
      className={className}
      aria-labelledby={title ? id : undefined}
      onClose={onClose}
      {...backdrop}
    >
      {open && (
        <>
          {title && (
            <div className="dialog-head">
              <h2 id={id}>{title}</h2>
            </div>
          )}
          <div className="dialog-body">{children}</div>
          {footer && <div className="dialog-foot">{footer}</div>}
        </>
      )}
    </dialog>
  )
}

// ---- Drawer (a sheet from the right, as wide as the reader wants it) --------------------------

const DRAWER_KEY = 'reflowfy.drawer'
const DRAWER_WIDTH = 720
// The same limits as `.drawer` in index.css, which holds the drawer to them whatever width is asked for.
const DRAWER_MIN = 400
const DRAWER_PAGE_STRIP = 64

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
  const ref = useRef<HTMLDialogElement>(null)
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
    ref.current!.style.width = `${d.width}px`
  }
  const onKeyDown = (e: KeyboardEvent) => {
    const step = e.shiftKey ? 100 : 20
    const to = { ArrowLeft: width + step, ArrowRight: width - step, Home: DRAWER_MIN, End: max }[e.key]
    if (to === undefined) return
    e.preventDefault()
    resize({ width: clamp(to), expanded: false })
  }

  useEffect(() => {
    const d = ref.current
    if (!d) return
    if (open && !d.open) {
      d.showModal()
      closeButton.current?.focus()
    }
    if (!open) {
      endDrag() // Esc in the middle of a drag
      if (d.open) d.close()
    }
  }, [open, endDrag])
  const backdrop = useBackdrop(ref, onClose)
  return (
    <dialog
      ref={ref}
      className="drawer"
      style={{ width: size.expanded ? '100vw' : size.width }}
      aria-labelledby="drawer-title"
      onClose={onClose}
      {...backdrop}
    >
      {open && (
        <>
          <div
            className="drawer-handle"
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
            <span className="drawer-grip">
              <GripVertical size={14} aria-hidden="true" />
            </span>
          </div>
          <div className="drawer-head">
            <div className="drawer-title">
              <div style={{ display: 'flex', alignItems: 'center', gap: 6 }}>
                <h2 id="drawer-title">{title}</h2>
                {copy && (
                  <CopyText text={copy}>
                    <></>
                  </CopyText>
                )}
              </div>
              {sub && <div className="dim" style={{ marginTop: 4, fontSize: 13 }}>{sub}</div>}
            </div>
            {actions && <div className="drawer-actions">{actions}</div>}
            <div className="drawer-tools">
              <button
                type="button"
                className="btn btn-ghost btn-icon drawer-expand"
                onClick={() => resize({ ...size, expanded: !size.expanded })}
                aria-label={size.expanded ? 'Restore panel width' : 'Expand panel'}
                title={size.expanded ? 'Restore panel width' : 'Expand panel'}
              >
                {size.expanded ? <Minimize2 size={16} /> : <Maximize2 size={16} />}
              </button>
              <button ref={closeButton} type="button" className="btn btn-ghost btn-icon" onClick={onClose} aria-label="Close">
                <X size={18} />
              </button>
            </div>
          </div>
          <div className="drawer-body">{children}</div>
        </>
      )}
    </dialog>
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
      to: `/executions/${e.execution_id}`,
    }))
    const all = [...pages, ...pipes, ...runs, ...execs]
    const t = q.trim().toLowerCase()
    if (!t) return [...pages, ...execs.slice(0, 5)]
    const byId = executions.filter((e) => e.execution_id.startsWith(t)).map((e) => ({
      group: 'Executions',
      label: `${e.pipeline_name} · ${shortId(e.execution_id)}`,
      sub: e.state,
      to: `/executions/${e.execution_id}`,
    }))
    const found = all.filter((i) => `${i.label} ${i.sub ?? ''}`.toLowerCase().includes(t))
    const seen = new Set<string>()
    return [...byId, ...found].filter((i) => (seen.has(i.to + i.label) ? false : (seen.add(i.to + i.label), true))).slice(0, 30)
  }, [q, executions, pipelines])

  const go = (i: Item | undefined) => {
    if (!i) return
    onClose()
    navigate(i.to)
  }

  let lastGroup = ''
  return (
    <Dialog open={open} onClose={onClose} className="palette" labelledBy="palette-label">
      <span id="palette-label" className="visually-hidden">
        Search
      </span>
      <div className="palette-input">
        <Search size={18} className="dim" aria-hidden="true" />
        <input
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
        <kbd>Esc</kbd>
      </div>
      <ul id="palette-list" role="listbox" aria-label="Results">
        {items.length === 0 && <li className="group">Nothing matches “{q}”. Try a pipeline name or the first characters of an execution ID.</li>}
        {items.map((i, n) => {
          const head = i.group !== lastGroup ? <li className="group" role="presentation" key={`g-${i.group}-${n}`}>{i.group}</li> : null
          lastGroup = i.group
          return [
            head,
            <li
              key={`${i.to}-${i.label}`}
              id={`opt-${n}`}
              role="option"
              aria-selected={n === sel}
              onMouseEnter={() => setSel(n)}
              onClick={() => go(i)}
            >
              <span>{i.label}</span>
              {i.sub && <span className="sub">{i.sub}</span>}
            </li>,
          ]
        })}
      </ul>
      <div className="palette-foot">
        <span>
          <kbd>↑</kbd> <kbd>↓</kbd> move
        </span>
        <span>
          <kbd>
            <CornerDownLeft size={10} />
          </kbd>{' '}
          open
        </span>
      </div>
    </Dialog>
  )
}
