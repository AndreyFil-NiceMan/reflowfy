import { useState, type ReactNode } from 'react'
import { ArrowDown, ArrowUp, ArrowUpDown, ListFilter, X } from 'lucide-react'
import { num } from '../lib/format'
import { Button } from '@/components/ui/button'
import { Checkbox } from '@/components/ui/checkbox'
import { Popover, PopoverContent, PopoverTrigger } from '@/components/ui/popover'
import { TableHead } from '@/components/ui/table'

export type Direction = 'desc' | 'asc'

export interface ColumnSort {
  /** How the list is sorted by this column now, or null when it is by another. */
  now: Direction | null
  /** What a press of the arrow says it does. */
  says: string
  onPress: () => void
}

export interface ColumnFilter {
  menu: ReactNode
  /** Something is picked in it. */
  on: boolean
  onClear: () => void
  /** The guide's name for it: the column's name, and the menu while it is open. */
  guide?: string
  /** A Tailwind width class of the menu. */
  width?: string
}

const BUTTON = 'inline-flex h-8 cursor-pointer items-center rounded-md text-xs font-medium hover:bg-accent hover:text-foreground'

/** A column of a list that is filtered and sorted where its values are: its name opens the filter,
 * its arrow sorts. A column with nothing to filter by is one button that sorts. */
export function ColumnHeader({ label, filter, sort, right }: { label: string; filter?: ColumnFilter; sort?: ColumnSort; right?: boolean }) {
  const [open, setOpen] = useState(false)
  const sorted = sort?.now ? 'text-foreground' : ''
  const arrow = sort?.now === 'desc' ? <ArrowDown size={14} /> : sort?.now === 'asc' ? <ArrowUp size={14} /> : <ArrowUpDown size={13} className="opacity-60" />
  return (
    <TableHead scope="col" className={right ? 'text-right' : undefined} aria-label={label} aria-sort={sort && (sort.now === 'desc' ? 'descending' : sort.now === 'asc' ? 'ascending' : 'none')}>
      <span className="-mx-2 inline-flex items-center gap-0.5">
        {filter && (
          <Popover open={open} onOpenChange={setOpen}>
            <PopoverTrigger
              aria-label={`Filter by ${label.toLowerCase()}${filter.on ? ' (on)' : ''}`}
              data-guide={open ? undefined : filter.guide}
              className={`${BUTTON} gap-1.5 px-2 aria-expanded:bg-accent aria-expanded:text-foreground ${filter.on ? 'bg-(--main-soft) text-link' : sorted}`}
            >
              {label}
              <ListFilter size={13} className={filter.on ? '' : 'opacity-60'} />
            </PopoverTrigger>
            <PopoverContent align="start" aria-label={`Filter by ${label.toLowerCase()}`} data-guide={open ? filter.guide : undefined} className={`gap-0 p-1.5 font-normal ${filter.width ?? 'w-60'}`}>
              {filter.menu}
              {filter.on && (
                <button type="button" className="mt-1.5 w-full cursor-pointer rounded-md border-t px-2 py-2 text-left text-sm text-muted-foreground hover:text-foreground" onClick={filter.onClear}>
                  Clear this filter
                </button>
              )}
            </PopoverContent>
          </Popover>
        )}
        {sort && (
          <button type="button" title={sort.says} aria-label={sort.says} className={`${BUTTON} ${filter ? 'w-7 justify-center' : 'gap-1.5 px-2'} ${sorted}`} onClick={sort.onPress}>
            {!filter && label}
            {arrow}
          </button>
        )}
      </span>
    </TableHead>
  )
}

/** One choice of a filter's menu, with how many rows it would show (null: not known). */
export function Choice({ on, onChange, count, children }: { on: boolean; onChange: () => void; count: number | null; children: ReactNode }) {
  return (
    <label className="flex cursor-pointer items-center gap-2.5 rounded-md px-2 py-1.5 text-sm font-normal hover:bg-accent">
      <Checkbox checked={on} onCheckedChange={onChange} />
      <span className="flex min-w-0 grow items-center gap-2 truncate">{children}</span>
      {count !== null && <span className="text-xs text-muted-foreground tabular-nums">{num(count)}</span>}
    </label>
  )
}

/** The choices of a filter after one more click on `one`. */
export const toggled = <T,>(all: T[], one: T) => (all.includes(one) ? all.filter((x) => x !== one) : [...all, one])

export interface FilterChip {
  name: string
  /** The address parameter that holds it. */
  param: string
  /** What is picked. */
  text: string
}

/** What a list is filtered by, above it, with how many rows pass (null: not known). */
export function FilterChips({ chips, count, onClear, onClearAll }: { chips: FilterChip[]; count: string | null; onClear: (param: string) => void; onClearAll: () => void }) {
  if (chips.length === 0) return null
  return (
    <div className="flex flex-wrap items-center gap-2 border-b px-4 py-2.5 text-sm" role="group" aria-label="Filters">
      {count !== null && <b className="mr-1 font-medium tabular-nums">{count}</b>}
      {chips.map((c) => (
        <span key={c.name} className="inline-flex h-7 max-w-full items-center gap-1.5 rounded-full border bg-muted/50 pr-1 pl-3">
          <span className="shrink-0 text-muted-foreground">{c.name}:</span>{' '}
          <span className="max-w-[60ch] truncate" title={c.text}>
            {c.text}
          </span>
          <button type="button" aria-label={`Clear ${c.name}`} className="grid size-5 shrink-0 cursor-pointer place-items-center rounded-full hover:bg-accent" onClick={() => onClear(c.param)}>
            <X size={13} />
          </button>
        </span>
      ))}
      <Button variant="ghost" size="sm" onClick={onClearAll}>
        Clear all
      </Button>
    </div>
  )
}
