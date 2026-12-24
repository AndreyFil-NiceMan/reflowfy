import { Fragment, useEffect, useState } from 'react'
import { createPortal } from 'react-dom'
import { Link } from 'react-router-dom'
import { ChevronRight } from 'lucide-react'

export interface Crumb {
  label: string
  to?: string
}

/** Page-owned breadcrumbs, rendered into the top bar. */
export function Crumbs({ items, title }: { items: Crumb[]; title: string }) {
  const [slot, setSlot] = useState<HTMLElement | null>(null)
  useEffect(() => setSlot(document.getElementById('crumbs-slot')), [])
  useEffect(() => {
    document.title = `${title} · Reflowfy`
  }, [title])
  if (!slot) return null
  return createPortal(
    <nav aria-label="Breadcrumb" className="flex min-w-0 items-center gap-2 text-muted-foreground">
      {items.map((c, i) => (
        <Fragment key={`${c.label}-${i}`}>
          {i > 0 && <ChevronRight size={14} aria-hidden="true" />}
          {c.to && i < items.length - 1 ? <Link to={c.to} className="hover:text-foreground">{c.label}</Link> : <span className="truncate font-medium text-foreground" aria-current="page">{c.label}</span>}
        </Fragment>
      ))}
    </nav>,
    slot,
  )
}
