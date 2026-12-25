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

const PRODUCT_NAMES: Record<Product, string> = {
  elasticsearch: 'Elasticsearch',
  kafka: 'Kafka',
  rabbitmq: 'RabbitMQ',
  s3: 'S3',
  postgresql: 'PostgreSQL',
  mysql: 'MySQL',
  mariadb: 'MariaDB',
  oracle: 'Oracle',
  sqlserver: 'SQL Server',
  sqlite: 'SQLite',
  snowflake: 'Snowflake',
  clickhouse: 'ClickHouse',
  duckdb: 'DuckDB',
}

/** Messages waiting in line between two rails: a message queue, such as IBM MQ. */
const Queue = createLucideIcon('queue', [
  ['path', { d: 'M2 6h20', key: 'top' }],
  ['path', { d: 'M2 18h20', key: 'bottom' }],
  ['rect', { x: '3', y: '10', width: '4', height: '4', rx: '0.5', key: 'first' }],
  ['rect', { x: '10', y: '10', width: '4', height: '4', rx: '0.5', key: 'second' }],
  ['rect', { x: '17', y: '10', width: '4', height: '4', rx: '0.5', key: 'third' }],
])

/** What is no product of its own, or cannot be told which. */
const ICONS: [string, LucideIcon, string?][] = [
  ['sql', Database, 'SQL database'],
  ['api', Globe, 'HTTP API'],
  ['ibmmq', Queue, 'IBM MQ'],
  ['mq', Queue],
  ['push', Inbox, 'Pushed records'],
  ['pipeline', Workflow, 'Another pipeline'],
  ['console', Terminal, 'Console'],
  ['fan', Boxes, 'Several destinations'],
]

const find = <T extends [string, ...unknown[]]>(list: T[], name: string) => list.find(([part]) => name.toLowerCase().includes(part))
const productOf = (of: Connector) => find(PRODUCTS, of.database ?? of.type)?.[1]

/** Each class behind one end of a pipeline: the API joins those of a list of destinations. */
export const connectorTypes = (of: Connector): string[] => [...new Set(of.type.split(', '))]

/** What the icon stands for, in words. One of the project's own that fits nothing keeps its name. */
export function connectorName(of: Connector): string {
  // The API cannot tell these without a run (`live.ts`).
  if (of.type === 'source') return 'Set when the run plans'
  if (of.type === 'destination') return 'Chosen per job'
  if (of.type.includes(', ')) return `Several destinations: ${of.type.split(', ').map((type) => connectorName({ ...of, type })).join(', ')}`
  const product = productOf(of)
  return product ? PRODUCT_NAMES[product] : (find(ICONS, of.type)?.[2] ?? of.type)
}

/** The product's own icon in the color of the text, else a plain icon of its kind. */
export function ConnectorIcon({ of }: { of: Connector }) {
  // Not the first one's: it would hide the others.
  if (of.type.includes(', ')) return <Boxes aria-hidden="true" />
  const product = productOf(of)
  if (product) {
    const { d, box = '0 0 24 24', weight }: ProductIcon = PRODUCT_ICONS[product]
    return (
      <svg className="product-icon" data-product={product} viewBox={box} fill="currentColor" aria-hidden="true">
        <path d={d} stroke={weight === undefined ? undefined : 'currentColor'} strokeWidth={weight} />
      </svg>
    )
  }
  const Icon = find(ICONS, of.type)?.[1] ?? Plug
  return <Icon aria-hidden="true" />
}

export function StepIcon({ mode }: { mode: 'batch' | 'per_record' | 'async' }) {
  const Icon = mode === 'per_record' ? Rows3 : mode === 'async' ? Zap : Cog
  return <Icon aria-hidden="true" />
}
