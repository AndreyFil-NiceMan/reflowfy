// Kibana (D14): a Discover link filtered by job or execution, over its time.

/** The data view deploy/observability/kibana creates over `reflowfy-logs-*`. */
const DATA_VIEW = 'reflowfy-logs'

/** The demo's `KIBANA_URL`; a deployment's is in `GET /config`. */
export const DEMO_KIBANA_URL = 'https://kibana.prod-eu.internal'

export interface LogFilter {
  job_id?: string
  execution_id?: string
}

/** The filter as Kibana's search bar shows it. */
export const logQuery = (filter: LogFilter): string =>
  (['execution_id', 'job_id'] as const)
    .filter((field) => filter[field])
    .map((field) => `${field}:"${filter[field]}"`)
    .join(' and ')

/** `from`/`to`: when it ran (Discover would show the last 15 minutes otherwise), with room for
 * the lines around it; no `to`: until now. */
export function kibanaLogsUrl(base: string, filter: LogFilter, from: string, to: string | null): string {
  const query = logQuery(filter)
  const start = new Date(Date.parse(from) - 60_000).toISOString()
  const end = to ? `'${new Date(Date.parse(to) + 5 * 60_000).toISOString()}'` : 'now'
  const range = `(time:(from:'${start}',to:${end}))`
  const app = `(index:'${DATA_VIEW}',query:(language:kuery,query:'${query}'))`
  let root = base
  while (root.endsWith('/')) root = root.slice(0, -1)
  return `${root}/app/discover#/?_g=${encodeURIComponent(range)}&_a=${encodeURIComponent(app)}`
}
