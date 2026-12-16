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
    <nav aria-label="Breadcrumb" style={{ display: 'contents' }}>
      {items.map((c, i) => (
        <Fragment key={`${c.label}-${i}`}>
          {i > 0 && <ChevronRight size={14} aria-hidden="true" />}
          {c.to && i < items.length - 1 ? <Link to={c.to}>{c.label}</Link> : <span aria-current="page">{c.label}</span>}
        </Fragment>
      ))}
    </nav>,
    slot,
  )
}
