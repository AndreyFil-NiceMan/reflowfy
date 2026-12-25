// The folders pipelines are in, as rows that open and close: one look and one way of working on every page.
import { useState } from 'react'
import { ChevronRight } from 'lucide-react'
import { num } from '../lib/format'

/** The folders of a page that are closed, kept in this browser. `page` names the page. */
export function useClosedFolders(page: string) {
  const key = `reflowfy.${page}.closed-folders`
  const [closed, setClosed] = useState<ReadonlySet<string>>(() => {
    try {
      const kept: unknown = JSON.parse(localStorage.getItem(key) ?? '[]')
      return new Set(Array.isArray(kept) ? kept.filter((f) => typeof f === 'string') : [])
    } catch {
      return new Set()
    }
  })
  /** Close or open these folders; the others stay as they are. */
  const setAll = (folders: string[], close: boolean) => {
    const next = new Set(closed)
    for (const f of folders) {
      if (close) next.add(f)
      else next.delete(f)
    }
    setClosed(next)
    try {
      localStorage.setItem(key, JSON.stringify([...next]))
    } catch {
      // No storage: they stay closed as long as this page.
    }
  }
  return { closed, setAll, toggle: (folder: string) => setAll([folder], !closed.has(folder)) }
}

/** A folder's name with an arrow and how many pipelines are in it. */
export function FolderToggle({ folder, count, closed, disabled, onToggle }: { folder: string; count: number; closed: boolean; disabled?: boolean; onToggle: () => void }) {
  return (
    <button type="button" className="folder-toggle" aria-expanded={!closed} aria-label={`${folder}/, ${num(count)} pipeline${count === 1 ? '' : 's'}`} disabled={disabled} title={`${folder}/`} onClick={onToggle}>
      <ChevronRight aria-hidden="true" />
      <span>{folder}/</span>
      <small className="num">{num(count)}</small>
    </button>
  )
}
