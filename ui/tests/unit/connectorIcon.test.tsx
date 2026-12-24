import { render } from '@testing-library/react'
import { describe, expect, it } from 'vitest'
import type { Connector } from '../../src/api/types'
import { toPipeline } from '../../src/api/live'
import { ConnectorIcon } from '../../src/components/ConnectorIcon'
import { PIPELINE } from './fakeApi'

// A small file's address is its contents (Vite inlines it), so a logo is told by its address.
const NAMES = new Map(
  Object.entries(import.meta.glob<string>('../../src/logos/*.svg', { eager: true, import: 'default' })).map(([path, src]) => [src, /(\w+)\.svg$/.exec(path)![1]]),
)

const shown = (type: string, database?: string) => {
  const { container } = render(<ConnectorIcon of={{ type, summary: type, database } satisfies Connector} />)
  const logo = container.querySelector('img')
  return logo ? NAMES.get(logo.getAttribute('src')!) : container.querySelector('svg')!.classList[1]
}

describe('ConnectorIcon', () => {
  it.each([
    ['ElasticSource', 'elasticsearch'],
    ['S3Source', 's3'],
    ['S3Destination', 's3'],
    ['KafkaDestination', 'kafka'],
    ['RabbitMQDestination', 'rabbitmq'],
    ['IBMMQDestination', 'ibm'],
    ['MyPostgresOrders', 'postgresql'],
  ])('shows the logo of %s', (type, logo) => expect(shown(type)).toBe(logo))

  it.each([
    ['postgresql', 'postgresql'],
    ['mysql', 'mysql'],
    ['mariadb', 'mariadb'],
    ['oracle', 'oracle'],
    ['mssql', 'sqlserver'],
    ['sqlite', 'sqlite'],
    ['snowflake', 'snowflake'],
    ['clickhouse', 'clickhouse'],
    ['duckdb', 'duckdb'],
    ['firebird', 'lucide-database'],
  ])('shows the database of an SQL source: %s', (database, logo) => expect(shown('SqlSource', database)).toBe(logo))

  it.each([
    ['SqlSource', 'lucide-database'],
    ['IDBasedAPISource', 'lucide-globe'],
    ['PipelineDestination', 'lucide-workflow'],
    ['Ledger', 'lucide-plug'],
  ])('shows a plain icon for %s', (type, icon) => expect(shown(type)).toBe(icon))
})

describe('The database of an SQL source', () => {
  const database = (connection_url: unknown) =>
    toPipeline({ ...PIPELINE, source: { type: 'SqlSource', config: { connection_url } } }, []).source.database

  it('is what its connection URL names', () => {
    expect(database('postgresql+psycopg2://u:***@h/db')).toBe('postgresql')
    expect(database('sqlite:///orders.db')).toBe('sqlite')
  })

  it('is unknown when a secret holds the URL', () => {
    expect(database({ $secret: 'DB_URL' })).toBeUndefined()
    expect(database('***')).toBeUndefined()
  })
})
