// What a pipeline reads from and writes to, in words: the one table of names, whatever draws them.
import type { Connector } from '../api/types'

const SYSTEM_NAMES = {
  elasticsearch: 'Elasticsearch',
  kafka: 'Kafka',
  rabbitmq: 'RabbitMQ',
  ibmmq: 'IBM MQ',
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
export type System = keyof typeof SYSTEM_NAMES

// Every list here goes by a part of the name, the first that fits: the API gives a class of the
// project's own as it is called there, and a database as its SQLAlchemy URL names it.
const CONNECTORS: [string, System][] = [
  ['elastic', 'elasticsearch'],
  ['kafka', 'kafka'],
  ['rabbit', 'rabbitmq'],
  ['ibmmq', 'ibmmq'],
  ['s3', 's3'],
]

const DATABASES: [string, System][] = [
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

/** What is no system of its own, or cannot be told which. */
const KINDS = [
  ['sql', 'SQL database'],
  ['api', 'HTTP API'],
  ['mq', null],
  ['push', 'Pushed records'],
  ['pipeline', 'Another pipeline'],
  ['console', 'Console'],
  ['fan', 'Several destinations'],
] as const
export type Kind = (typeof KINDS)[number][0]

const find = <T extends readonly [string, ...unknown[]]>(list: readonly T[], name: string) => list.find(([part]) => name.toLowerCase().includes(part))

export const systemOf = (of: Connector) => find([...CONNECTORS, ...DATABASES], of.database ?? of.type)?.[1]
export const kindOf = (of: Connector): Kind | undefined => find(KINDS, of.type)?.[0]

/** Each class behind one end of a pipeline: the API joins those of a list of destinations. */
export const connectorTypes = (of: Connector): string[] => [...new Set(of.type.split(', '))]

/** What a connector stands for, in words. One of the project's own that fits nothing keeps its name. */
export function connectorName(of: Connector): string {
  // The API cannot tell these without a run (`live.ts`).
  if (of.type === 'source') return 'Set when the run plans'
  if (of.type === 'destination') return 'Chosen per job'
  if (of.type.includes(', ')) return `Several destinations: ${of.type.split(', ').map((type) => connectorName({ ...of, type })).join(', ')}`
  const system = systemOf(of)
  return system ? SYSTEM_NAMES[system] : (find(KINDS, of.type)?.[1] ?? of.type)
}

/** `KafkaDestination`, `kafka` → `kafka`: a connector's class without what it is. */
export const bareName = (type: string) => type.replace(/(Source|Destination)$/, '').toLowerCase()

/** The system whose own connector `type` is: `RabbitMQDestination`, not `MyRabbitMQDestination`. */
export function systemNamed(type: string): string | undefined {
  const name = bareName(type)
  const system = CONNECTORS.find(([part, id]) => name === part || name === id)?.[1]
  return system && SYSTEM_NAMES[system]
}
