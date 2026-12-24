import { Boxes, Cloud, Cog, Database, Globe, Inbox, Layers, MessagesSquare, Plug, Rows3, Search, Terminal, Workflow, Zap, type LucideIcon } from 'lucide-react'

// By a part of the type's name: the API gives a class of the project's own as it is called there.
const ICONS: [string, LucideIcon][] = [
  ['elastic', Search],
  ['sql', Database],
  ['s3', Cloud],
  ['api', Globe],
  ['kafka', Layers],
  ['mq', MessagesSquare],
  ['push', Inbox],
  ['pipeline', Workflow],
  ['console', Terminal],
  ['fan', Boxes],
]

export function ConnectorIcon({ type }: { type: string }) {
  const Icon = ICONS.find(([part]) => type.toLowerCase().includes(part))?.[1] ?? Plug
  return <Icon aria-hidden="true" />
}

export function StepIcon({ mode }: { mode: 'batch' | 'per_record' | 'async' }) {
  const Icon = mode === 'per_record' ? Rows3 : mode === 'async' ? Zap : Cog
  return <Icon aria-hidden="true" />
}
