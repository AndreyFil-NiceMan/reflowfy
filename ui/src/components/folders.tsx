// The folders pipelines are in, as rows that open and close: one look and one way of working on every page.
import { useState } from 'react'
import { ChevronRight } from 'lucide-react'
import { num } from '../lib/format'

/** Which folders of a page are closed, kept in this browser. `page` names the page, `start` how a
 * folder is until someone clicks it: the browser keeps only the ones that are not so. */
export function useFolders(page: string, start: 'open' | 'closed') {
  const key = `reflowfy.${page}.${start === 'open' ? 'closed' : 'open'}-folders`
  const [changed, setChanged] = useState<ReadonlySet<string>>(() => {
    try {
      const kept: unknown = JSON.parse(localStorage.getItem(key) ?? '[]')
      return new Set(Array.isArray(kept) ? kept.filter((f) => typeof f === 'string') : [])
    } catch {
      return new Set()
    }
  })
  const isClosed = (folder: string) => changed.has(folder) === (start === 'open')
  /** Close or open these folders; the others stay as they are. */
  const setAll = (folders: string[], close: boolean) => {
    const next = new Set(changed)
    for (const f of folders) {
      if (close === (start === 'open')) next.add(f)
      else next.delete(f)
    }
    setChanged(next)
    try {
      localStorage.setItem(key, JSON.stringify([...next]))
    } catch {
      // No storage: they stay so as long as this page.
    }
  }
  return { isClosed, setAll, toggle: (folder: string) => setAll([folder], !isClosed(folder)) }
}

/** A folder's name with an arrow and how many pipelines are in it. */
export function FolderToggle({ folder, count, closed, disabled, onToggle }: { folder: string; count: number; closed: boolean; disabled?: boolean; onToggle: () => void }) {
  return (
    <button type="button" className="folder-toggle" aria-expanded={!closed} aria-label={`${folder}, ${num(count)} pipeline${count === 1 ? '' : 's'}`} disabled={disabled} title={folder} onClick={onToggle}>
      <ChevronRight aria-hidden="true" />
      <span>{folder}</span>
      <small className="num">{num(count)}</small>
    </button>
  )
}
