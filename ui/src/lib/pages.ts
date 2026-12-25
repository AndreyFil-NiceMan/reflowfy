// The console's pages, as the sidebar and the command palette list them.
import { Activity, CalendarClock, CircleAlert, Inbox, LayoutGrid, ListOrdered, Settings, Workflow, type LucideIcon } from 'lucide-react'

export interface ConsolePage {
  to: string
  label: string
  icon: LucideIcon
  /** Under Admin in the sidebar. */
  admin?: boolean
}

export const PAGES: ConsolePage[] = [
  { to: '/', label: 'Overview', icon: LayoutGrid },
  { to: '/executions', label: 'Executions', icon: ListOrdered },
  { to: '/pipelines', label: 'Pipelines', icon: Workflow },
  { to: '/errors', label: 'Errors', icon: CircleAlert },
  { to: '/schedules', label: 'Schedules', icon: CalendarClock },
  { to: '/dlq', label: 'DLQ', icon: Inbox },
  { to: '/system', label: 'System', icon: Activity, admin: true },
  { to: '/settings', label: 'Settings', icon: Settings, admin: true },
]
