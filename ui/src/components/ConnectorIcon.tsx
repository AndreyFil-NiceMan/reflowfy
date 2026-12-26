import { Boxes, Cog, Database, Globe, Inbox, Plug, Rows3, Terminal, Workflow, Zap, createLucideIcon, type LucideIcon } from 'lucide-react'
import type { Connector } from '../api/types'
import { kindOf, systemOf, type Kind, type System } from '../lib/connectors'
import { PRODUCT_ICONS, type Product, type ProductIcon } from './productIcons'

/** Messages waiting in line between two rails: a message queue, such as IBM MQ. */
const Queue = createLucideIcon('queue', [
  ['path', { d: 'M2 6h20', key: 'top' }],
  ['path', { d: 'M2 18h20', key: 'bottom' }],
  ['rect', { x: '3', y: '10', width: '4', height: '4', rx: '0.5', key: 'first' }],
  ['rect', { x: '10', y: '10', width: '4', height: '4', rx: '0.5', key: 'second' }],
  ['rect', { x: '17', y: '10', width: '4', height: '4', rx: '0.5', key: 'third' }],
])

const KIND_ICONS: Record<Kind, LucideIcon> = {
  sql: Database,
  api: Globe,
  mq: Queue,
  push: Inbox,
  pipeline: Workflow,
  console: Terminal,
  fan: Boxes,
}

const hasIcon = (system: System): system is Product => system in PRODUCT_ICONS

/** The product's own icon in the color of the text, else a plain icon of its kind. */
export function ConnectorIcon({ of }: { of: Connector }) {
  // Not the first one's: it would hide the others.
  if (of.type.includes(', ')) return <Boxes aria-hidden="true" />
  const product = systemOf(of)
  if (product && hasIcon(product)) {
    const { d, box = '0 0 24 24', weight }: ProductIcon = PRODUCT_ICONS[product]
    return (
      <svg className="product-icon" data-product={product} viewBox={box} fill="currentColor" aria-hidden="true">
        <path d={d} stroke={weight === undefined ? undefined : 'currentColor'} strokeWidth={weight} />
      </svg>
    )
  }
  const kind = kindOf(of)
  const Icon = kind ? KIND_ICONS[kind] : Plug
  return <Icon aria-hidden="true" />
}

export function StepIcon({ mode }: { mode: 'batch' | 'per_record' | 'async' }) {
  const Icon = mode === 'per_record' ? Rows3 : mode === 'async' ? Zap : Cog
  return <Icon aria-hidden="true" />
}
