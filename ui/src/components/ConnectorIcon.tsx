import { Boxes, Cog, Database, Globe, Inbox, MessagesSquare, Plug, Rows3, Terminal, Workflow, Zap, type LucideIcon } from 'lucide-react'
import clickhouse from '../logos/clickhouse.svg'
import duckdb from '../logos/duckdb.svg'
import elasticsearch from '../logos/elasticsearch.svg'
import ibm from '../logos/ibm.svg'
import kafka from '../logos/kafka.svg'
import mariadb from '../logos/mariadb.svg'
import mysql from '../logos/mysql.svg'
import oracle from '../logos/oracle.svg'
import postgresql from '../logos/postgresql.svg'
import rabbitmq from '../logos/rabbitmq.svg'
import s3 from '../logos/s3.svg'
import snowflake from '../logos/snowflake.svg'
import sqlite from '../logos/sqlite.svg'
import sqlserver from '../logos/sqlserver.svg'
import type { Connector } from '../api/types'

// Both lists go by a part of the name, the first that fits: the API gives a class of the project's
// own as it is called there, and a database as its SQLAlchemy URL names it.
const LOGOS: [string, string][] = [
  ['elastic', elasticsearch],
  ['kafka', kafka],
  ['rabbit', rabbitmq],
  ['ibm', ibm],
  ['s3', s3],
  ['postgres', postgresql],
  ['mysql', mysql],
  ['mariadb', mariadb],
  ['oracle', oracle],
  ['mssql', sqlserver],
  ['sqlserver', sqlserver],
  ['sqlite', sqlite],
  ['snowflake', snowflake],
  ['clickhouse', clickhouse],
  ['duckdb', duckdb],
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

/** The product's logo, else a plain icon of its kind. */
export function ConnectorIcon({ of }: { of: Connector }) {
  const logo = find(LOGOS, of.database ?? of.type)
  if (logo) return <img className="connector-logo" src={logo} alt="" />
  const Icon = find(ICONS, of.type) ?? Plug
  return <Icon aria-hidden="true" />
}

export function StepIcon({ mode }: { mode: 'batch' | 'per_record' | 'async' }) {
  const Icon = mode === 'per_record' ? Rows3 : mode === 'async' ? Zap : Cog
  return <Icon aria-hidden="true" />
}
