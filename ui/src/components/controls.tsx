// The console's lists, menus and tips: Base UI does the behavior (keyboard, focus, placing,
// screen readers), controls.css the look.
import type { ReactElement, ReactNode } from 'react'
import { Combobox } from '@base-ui/react/combobox'
import { Menu } from '@base-ui/react/menu'
import { Select } from '@base-ui/react/select'
import { Tooltip } from '@base-ui/react/tooltip'
import { Check, ChevronDown, Search } from 'lucide-react'
import './controls.css'

export interface Option {
  value: string
  label: string
  disabled?: boolean
}

interface PickProps {
  label: string
  value: string
  options: Option[]
  onChange: (value: string) => void
}

export function Pick({ label, value, options, onChange }: PickProps) {
  return (
    <Select.Root items={options} value={value} onValueChange={(v) => onChange(v ?? '')} modal={false}>
      <Select.Trigger className="select select-sm pick" aria-label={label}>
        <Select.Value />
        <ChevronDown size={14} aria-hidden="true" />
      </Select.Trigger>
      <Select.Portal>
        <Select.Positioner className="popup-layer" sideOffset={6} align="start" alignItemWithTrigger={false}>
          <Select.Popup className="popup">
            <Select.List className="popup-list">
              {options.map((o) => (
                <Select.Item key={o.value} value={o.value} disabled={o.disabled} className="popup-item">
                  <Select.ItemText>{o.label}</Select.ItemText>
                  <Select.ItemIndicator className="popup-check"><Check size={14} aria-hidden="true" /></Select.ItemIndicator>
                </Select.Item>
              ))}
            </Select.List>
          </Select.Popup>
        </Select.Positioner>
      </Select.Portal>
    </Select.Root>
  )
}

/** A Pick for long lists: type to narrow it. */
export function SearchPick({ label, value, options, onChange }: PickProps) {
  const chosen = options.find((o) => o.value === value) ?? null
  return (
    <Combobox.Root items={options} value={chosen} onValueChange={(o) => onChange(o?.value ?? '')} isItemEqualToValue={(a, b) => a.value === b.value}>
      <Combobox.Trigger className="select select-sm pick" aria-label={label}>
        <span>{chosen?.label ?? value}</span>
        <ChevronDown size={14} aria-hidden="true" />
      </Combobox.Trigger>
      <Combobox.Portal>
        <Combobox.Positioner className="popup-layer" sideOffset={6} align="start">
          <Combobox.Popup className="popup" aria-label={label}>
            <div className="popup-search">
              <Search size={14} aria-hidden="true" />
              <Combobox.Input placeholder="Search" aria-label={`Search: ${label}`} />
            </div>
            <Combobox.Empty className="popup-empty">Nothing matches.</Combobox.Empty>
            <Combobox.List className="popup-list">
              {(o: Option) => (
                <Combobox.Item key={o.value} value={o} disabled={o.disabled} className="popup-item">
                  {o.label}
                  <Combobox.ItemIndicator className="popup-check"><Check size={14} aria-hidden="true" /></Combobox.ItemIndicator>
                </Combobox.Item>
              )}
            </Combobox.List>
          </Combobox.Popup>
        </Combobox.Positioner>
      </Combobox.Portal>
    </Combobox.Root>
  )
}

export function Tip({ text, children }: { text: ReactNode; children: ReactElement }) {
  return (
    <Tooltip.Root>
      <Tooltip.Trigger render={children} delay={300} />
      <Tooltip.Portal>
        <Tooltip.Positioner className="popup-layer" sideOffset={6}>
          <Tooltip.Popup className="tip">{text}</Tooltip.Popup>
        </Tooltip.Positioner>
      </Tooltip.Portal>
    </Tooltip.Root>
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
    <Menu.Root modal={false}>
      <Menu.Trigger render={button} />
      <Menu.Portal>
        <Menu.Positioner className="popup-layer" sideOffset={6} align="end">
          <Menu.Popup className="popup">
            {actions.map((a) => [
              a.apart && <Menu.Separator key={`${a.label}-rule`} className="popup-rule" />,
              <Menu.Item key={a.label} className="popup-item" onClick={a.run}>
                {a.icon}
                {a.label}
              </Menu.Item>,
            ])}
          </Menu.Popup>
        </Menu.Positioner>
      </Menu.Portal>
    </Menu.Root>
  )
}
