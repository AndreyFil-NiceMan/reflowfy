// How far back a screen reads: the ranges of the history's pages.
import { plural } from './format'

export type RangeKey = '24h' | '7d' | '30d'
export const RANGE_HOURS: Record<RangeKey, number> = { '24h': 24, '7d': 168, '30d': 720 }

/** How long after an answer a page that stays open reads its range again: a day as often as the
 * rest of the console, more rarely. */
export const rereadAfter = (range: RangeKey): number => (range === '24h' ? 15_000 : 60_000)

/** History is kept 30 days by default (`max_range_days` of `/analytics/status` says how far a
 * read may go back); Postgres keeps finished runs about a day. */
export function rangeAllowed(range: RangeKey, hasHistory: boolean, maxDays = 30): boolean {
  return range === '24h' || (hasHistory && RANGE_HOURS[range] <= maxDays * 24)
}

/** Why a range that goes too far back cannot be chosen. */
export const tooFarBack = (hasHistory: boolean, maxDays: number): string =>
  hasHistory ? `This deployment keeps ${plural(maxDays, 'day')} of history` : 'Older than Postgres keeps finished runs: needs ClickHouse history'
