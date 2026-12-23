import { num } from './format'

/** A limit a run or a pipeline has: 0 and null are none. */
export const limitText = (n: number | null, unit: 'jobs' | 'records') => (n ? `${num(n)} ${unit} / min` : 'None')

/** The limits a run was queued with: null is the pipeline's own, so not said; 0 lifts it. */
export function queuedLimits(j: { rate_limit: number | null; record_rate_limit: number | null }): string[] {
  const say = (n: number | null, unit: 'jobs' | 'records') => (n === null ? [] : [n === 0 ? `No limit on ${unit}` : limitText(n, unit)])
  return [...say(j.rate_limit, 'jobs'), ...say(j.record_rate_limit, 'records')]
}
