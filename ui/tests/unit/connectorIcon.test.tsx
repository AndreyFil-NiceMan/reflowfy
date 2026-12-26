import { render } from '@testing-library/react'
import { describe, expect, it } from 'vitest'
import type { Connector } from '../../src/api/types'
import { toPipeline } from '../../src/api/live'
import { ConnectorIcon } from '../../src/components/ConnectorIcon'
import { connectorName } from '../../src/lib/connectors'
import { PIPELINE } from './fakeApi'

const shown = (type: string, database?: string) => {
  const { container } = render(<ConnectorIcon of={{ type, summary: type, database } satisfies Connector} />)
  const icon = container.querySelector('svg')!
  return icon.dataset.product ?? icon.classList[1]
}

describe('ConnectorIcon', () => {
  it.each([
    ['ElasticSource', 'elasticsearch'],
    ['S3Source', 's3'],
    ['S3Destination', 's3'],
    ['KafkaDestination', 'kafka'],
    ['RabbitMQDestination', 'rabbitmq'],
    ['MyPostgresOrders', 'postgresql'],
  ])('shows the icon of the product of %s', (type, icon) => expect(shown(type)).toBe(icon))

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
  ])('shows the database of an SQL source: %s', (database, icon) => expect(shown('SqlSource', database)).toBe(icon))

  it.each([
    ['SqlSource', 'lucide-database'],
    ['IDBasedAPISource', 'lucide-globe'],
    ['IBMMQDestination', 'lucide-queue'],
    ['PipelineDestination', 'lucide-workflow'],
    ['Ledger', 'lucide-plug'],
    ['KafkaDestination, S3Destination', 'lucide-boxes'],
  ])('shows a plain icon for %s', (type, icon) => expect(shown(type)).toBe(icon))
})

describe('connectorName', () => {
  it.each([
    ['ElasticSource', undefined, 'Elasticsearch'],
    ['SqlSource', 'postgresql', 'PostgreSQL'],
    ['SqlSource', undefined, 'SQL database'],
    ['IDBasedAPISource', undefined, 'HTTP API'],
    ['IBMMQDestination', undefined, 'IBM MQ'],
    ['ActiveMQDestination', undefined, 'ActiveMQDestination'],
    ['Ledger', undefined, 'Ledger'],
    ['RabbitMQDestination, RabbitMQDestination', undefined, 'Several destinations: RabbitMQ, RabbitMQ'],
    ['e2e_ac_route, AcChild', undefined, 'Several destinations: e2e_ac_route, AcChild'],
    ['source', undefined, 'Set when the run plans'],
    ['destination', undefined, 'Chosen per job'],
  ])('names %s (%s) as %s', (type, database, name) => expect(connectorName({ type, summary: type, database })).toBe(name))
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
