import { Boxes, Cog, Database, Globe, Inbox, MessagesSquare, Plug, Rows3, Terminal, Workflow, Zap, type LucideIcon } from 'lucide-react'
import type { Connector } from '../api/types'
import { PRODUCT_ICONS, type Product, type ProductIcon } from './productIcons'

// Both lists go by a part of the name, the first that fits: the API gives a class of the project's
// own as it is called there, and a database as its SQLAlchemy URL names it.
const PRODUCTS: [string, Product][] = [
  ['elastic', 'elasticsearch'],
  ['kafka', 'kafka'],
  ['rabbit', 'rabbitmq'],
  ['ibm', 'ibm'],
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

/** What is no product of its own, or cannot be told which. */
const ICONS: [string, LucideIcon][] = [
  ['sql', Database],
  ['api', Globe],
  ['mq', MessagesSquare],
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
