/** Whether two values say the same: plain data by what is in it, a function by itself. A read that is
 * asked again answers with new objects, mostly of the same values. */
export function sameValues(a: unknown, b: unknown): boolean {
  if (Object.is(a, b)) return true
  if (typeof a !== 'object' || typeof b !== 'object' || a === null || b === null || Array.isArray(a) !== Array.isArray(b)) return false
  const [of, other] = [a as Record<string, unknown>, b as Record<string, unknown>]
  const keys = Object.keys(of)
  return keys.length === Object.keys(other).length && keys.every((k) => k in other && sameValues(of[k], other[k]))
}
