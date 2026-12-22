import { createContext, useCallback, useContext, useEffect, useMemo, useRef, useState, type MouseEvent, type ReactNode, type RefObject } from 'react'
import { useNavigate } from 'react-router-dom'
import { CircleAlert, CircleCheck, CornerDownLeft, Search, X } from 'lucide-react'
import { useStore } from '../api/store'
import { shortId } from '../lib/format'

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

export function Drawer({ open, onClose, title, sub, children }: { open: boolean; onClose: () => void; title: ReactNode; sub?: ReactNode; children: ReactNode }) {
  const ref = useRef<HTMLDialogElement>(null)
  useEffect(() => {
    const d = ref.current
    if (!d) return
    if (open && !d.open) d.showModal()
    if (!open && d.open) d.close()
  }, [open])
  const backdrop = useBackdrop(ref, onClose)
  return (
    <dialog
      ref={ref}
      className="drawer"
      aria-labelledby="drawer-title"
      onClose={onClose}
      {...backdrop}
    >
      {open && (
        <>
          <div className="drawer-head">
            <div style={{ minWidth: 0 }}>
              <h2 id="drawer-title">{title}</h2>
              {sub && <div className="dim" style={{ marginTop: 4, fontSize: 13 }}>{sub}</div>}
            </div>
            <button className="btn btn-ghost btn-icon" style={{ marginLeft: 'auto' }} onClick={onClose} aria-label="Close">
              <X size={18} />
            </button>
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
