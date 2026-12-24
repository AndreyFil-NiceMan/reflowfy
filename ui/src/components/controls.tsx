// The console's lists, menus, tips and choices, put together from shadcn/ui's parts
// (src/components/ui).
import type { ComponentProps, ReactElement, ReactNode } from 'react'
import { cn } from 'cn'
import { Button } from '@/components/ui/button'
import { Card } from '@/components/ui/card'
import { Combobox, ComboboxContent, ComboboxEmpty, ComboboxInput, ComboboxItem, ComboboxList, ComboboxTrigger } from '@/components/ui/combobox'
import { DropdownMenu, DropdownMenuContent, DropdownMenuItem, DropdownMenuSeparator, DropdownMenuTrigger } from '@/components/ui/dropdown-menu'
import { FieldDescription, FieldError } from '@/components/ui/field'
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from '@/components/ui/select'
import { ToggleGroup, ToggleGroupItem } from '@/components/ui/toggle-group'
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip'

export interface Option {
  value: string
  label: string
  disabled?: boolean
}

interface PickProps {
  /** Its name for a screen reader; none when a label names it by its `id`. */
  label?: string
  value: string
  options: Option[]
  onChange: (value: string) => void
  id?: string
  className?: string
  'aria-invalid'?: boolean
  'aria-describedby'?: string
}

export function Pick({ label, value, options, onChange, ...trigger }: PickProps) {
  return (
    <Select items={options} value={value} onValueChange={(v) => onChange(v ?? '')} modal={false}>
      <SelectTrigger aria-label={label} {...trigger}>
        <SelectValue />
      </SelectTrigger>
      <SelectContent align="start" alignItemWithTrigger={false}>
        {options.map((o) => (
          <SelectItem key={o.value} value={o.value} disabled={o.disabled}>
            {o.label}
          </SelectItem>
        ))}
      </SelectContent>
    </Select>
  )
}

/** A Pick for long lists: type to narrow it. */
export function SearchPick({ label, value, options, onChange, className, ...trigger }: PickProps) {
  const chosen = options.find((o) => o.value === value) ?? null
  return (
    <Combobox autoHighlight items={options} value={chosen} onValueChange={(o) => onChange(o?.value ?? '')} isItemEqualToValue={(a, b) => a.value === b.value}>
      <ComboboxTrigger aria-label={label} render={<Button variant="outline" className={cn('justify-between font-normal', className)} />} {...trigger}>
        <span className="truncate">{chosen?.label ?? value}</span>
      </ComboboxTrigger>
      <ComboboxContent aria-label={label}>
        <ComboboxInput showTrigger={false} placeholder="Search" aria-label={`Search: ${label ?? 'the list'}`} />
        <ComboboxEmpty>Nothing matches.</ComboboxEmpty>
        <ComboboxList>
          {(o: Option) => (
            <ComboboxItem key={o.value} value={o} disabled={o.disabled}>
              {o.label}
            </ComboboxItem>
          )}
        </ComboboxList>
      </ComboboxContent>
    </Combobox>
  )
}

export function Tip({ text, children }: { text: ReactNode; children: ReactElement }) {
  return (
    <Tooltip>
      <TooltipTrigger render={children} delay={300} />
      <TooltipContent>{text}</TooltipContent>
    </Tooltip>
  )
}

export interface Action {
  label: string
  icon: ReactNode
  run: () => void
  /** Set apart from the actions above it. */
  apart?: boolean
}

export function ActionMenu({ button, actions }: { button: ReactElement; actions: Action[] }) {
  return (
    <DropdownMenu modal={false}>
      <DropdownMenuTrigger render={button} />
      <DropdownMenuContent align="end" className="w-auto min-w-44">
        {actions.map((a) => [
          a.apart && <DropdownMenuSeparator key={`${a.label}-rule`} />,
          <DropdownMenuItem key={a.label} onClick={a.run}>
            {a.icon}
            {a.label}
          </DropdownMenuItem>,
        ])}
      </DropdownMenuContent>
    </DropdownMenu>
  )
}

export interface Choice<T extends string> {
  value: T
  label: ReactNode
  count?: ReactNode
  disabled?: boolean
  title?: string
}

/** One of a few, all in view. Pressing the chosen one again keeps it. */
export function Segmented<T extends string>({
  value,
  choices,
  onChange,
  className,
  ...named
}: { value: T; choices: Choice<T>[]; onChange: (value: T) => void } & Omit<ComponentProps<'div'>, 'onChange' | 'defaultValue' | 'style'>) {
  return (
    <ToggleGroup spacing={0} value={[value]} onValueChange={([v]) => v !== undefined && onChange(v as T)} className={cn('h-8 bg-muted p-[3px]', className)} {...named}>
      {choices.map((c) => (
        <ToggleGroupItem
          key={c.value}
          value={c.value}
          disabled={c.disabled}
          title={c.title}
          className="h-full rounded-md! px-3! text-foreground/60 hover:bg-transparent aria-pressed:bg-card aria-pressed:text-foreground aria-pressed:shadow-sm dark:text-muted-foreground dark:aria-pressed:bg-input/50"
        >
          {c.label}
          {c.count !== undefined && <span className="text-xs font-normal text-muted-foreground tabular-nums">{c.count}</span>}
        </ToggleGroupItem>
      ))}
    </ToggleGroup>
  )
}

/** Under a field: what to type, or what is wrong with it. */
export function Hint({ error, ...props }: { error: boolean; id: string; role?: string; children: ReactNode }) {
  return error ? <FieldError {...props} /> : <FieldDescription {...props} />
}

/** One figure: what it counts, how much, and what to make of it. */
export function Stat({ name, value, note, bad }: { name: string; value: ReactNode; note: ReactNode; bad?: boolean }) {
  return (
    <Card size="sm" className="gap-1 px-4">
      <span className="text-sm text-muted-foreground">{name}</span>
      <span className={cn('text-2xl font-semibold tracking-tight tabular-nums', bad && 'text-fail')}>{value}</span>
      <span className="text-xs text-muted-foreground">{note}</span>
    </Card>
  )
}
