// How far back a screen reads: the ranges of the history's pages.
export type RangeKey = '24h' | '7d' | '30d'
export const RANGE_HOURS: Record<RangeKey, number> = { '24h': 24, '7d': 168, '30d': 720 }

/** History is kept 30 days by default (`max_range_days` of `/analytics/status` says how far a
 * read may go back); Postgres keeps finished runs about a day. */
export function rangeAllowed(range: RangeKey, hasHistory: boolean, maxDays = 30): boolean {
  return range === '24h' || (hasHistory && RANGE_HOURS[range] <= maxDays * 24)
}
