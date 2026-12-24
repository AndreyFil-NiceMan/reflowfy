import { Boxes, Cog, Database, Globe, Inbox, Plug, Rows3, Terminal, Workflow, Zap, createLucideIcon, type LucideIcon } from 'lucide-react'
import type { Connector } from '../api/types'
import { PRODUCT_ICONS, type Product, type ProductIcon } from './productIcons'

// Both lists go by a part of the name, the first that fits: the API gives a class of the project's
// own as it is called there, and a database as its SQLAlchemy URL names it.
const PRODUCTS: [string, Product][] = [
  ['elastic', 'elasticsearch'],
  ['kafka', 'kafka'],
  ['rabbit', 'rabbitmq'],
  ['s3', 's3'],
  ['postgres', 'postgresql'],
  ['mysql', 'mysql'],
  ['mariadb', 'mariadb'],
  ['oracle', 'oracle'],
  ['mssql', 'sqlserver'],
  ['sqlserver', 'sqlserver'],
  ['sqlite', 'sqlite'],
  ['snowflake', 'snowflake'],
  ['clickhouse', 'clickhouse'],
  ['duckdb', 'duckdb'],
]

/** Messages waiting in line between two rails: a message queue, such as IBM MQ. */
const Queue = createLucideIcon('queue', [
  ['path', { d: 'M2 6h20', key: 'top' }],
  ['path', { d: 'M2 18h20', key: 'bottom' }],
  ['rect', { x: '3', y: '10', width: '4', height: '4', rx: '0.5', key: 'first' }],
  ['rect', { x: '10', y: '10', width: '4', height: '4', rx: '0.5', key: 'second' }],
  ['rect', { x: '17', y: '10', width: '4', height: '4', rx: '0.5', key: 'third' }],
])

/** What is no product of its own, or cannot be told which. */
const ICONS: [string, LucideIcon][] = [
  ['sql', Database],
  ['api', Globe],
  ['mq', Queue],
  ['push', Inbox],
  ['pipeline', Workflow],
  ['console', Terminal],
  ['fan', Boxes],
]

const find = <T,>(list: [string, T][], name: string) => list.find(([part]) => name.toLowerCase().includes(part))?.[1]

/** The product's own icon in the color of the text, else a plain icon of its kind. */
export function ConnectorIcon({ of }: { of: Connector }) {
  const product = find(PRODUCTS, of.database ?? of.type)
  if (product) {
    const { d, box = '0 0 24 24', weight }: ProductIcon = PRODUCT_ICONS[product]
    return (
      <svg className="product-icon" data-product={product} viewBox={box} fill="currentColor" aria-hidden="true">
        <path d={d} stroke={weight === undefined ? undefined : 'currentColor'} strokeWidth={weight} />
      </svg>
    )
  }
  const Icon = find(ICONS, of.type) ?? Plug
  return <Icon aria-hidden="true" />
}

export function StepIcon({ mode }: { mode: 'batch' | 'per_record' | 'async' }) {
  const Icon = mode === 'per_record' ? Rows3 : mode === 'async' ? Zap : Cog
  return <Icon aria-hidden="true" />
}
