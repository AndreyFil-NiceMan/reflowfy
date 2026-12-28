// A day as a parameter holds it: YYYY-MM-DD, with no time and no zone.

/** The day a text names, at the reader's midnight; null for anything else, 2026-02-30 too. */
export function dayOf(text: string): Date | null {
  const m = /^(\d{4})-(\d{2})-(\d{2})$/.exec(text)
  if (!m) return null
  const d = new Date(Number(m[1]), Number(m[2]) - 1, Number(m[3]))
  return dayText(d) === text ? d : null
}

/** A date's own day where the reader is: toISOString would give the day before, east of London. */
export const dayText = (d: Date) => `${String(d.getFullYear()).padStart(4, '0')}-${String(d.getMonth() + 1).padStart(2, '0')}-${String(d.getDate()).padStart(2, '0')}`
