// JSON whose whole numbers keep every digit. JavaScript's numbers hold 53 bits, so JSON.parse
// reads 1234567890123456789 as 1234567890123456800: a run then got other ids than the reader
// typed. Here such a number is a BigInt, which only `stringify` below can write.
// What the reader types keeps its text too (`parseTyped`): 10.0 is a decimal number to Python, and
// JavaScript would write it as 10.

const MARK = 'exact-number:3f9c1b:'
// A string (skipped whole, so the digits in it are left alone) or a number.
const TOKEN = /"[^"\\]*(?:\\.[^"\\]*)*"|-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?/g
/** Only a text with a long run of digits, or an exponent of three, needs the second reading. */
const SUSPECT = /\d{16}|[eE]\+?\d{3}/

/** A typed number that JavaScript would write differently, as it was typed. */
export class TypedNumber {
  readonly text: string
  constructor(text: string) {
    this.text = text
  }
}

function kept(token: string): string {
  if (token.startsWith('"')) return token
  const n = Number(token)
  if (/^-?\d+$/.test(token)) return Number.isSafeInteger(n) ? token : `"${MARK}${token}"`
  if (!Number.isFinite(n)) throw new SyntaxError(`${token} is too large for a number`)
  return token
}

/** JSON.parse, with whole numbers past 2^53 as BigInt. Throws what JSON.parse throws. */
export function parse(text: string): unknown {
  const plain: unknown = JSON.parse(text)
  if (!SUSPECT.test(text)) return plain
  return JSON.parse(text.replace(TOKEN, kept), (_, v: unknown) => (typeof v === 'string' && v.startsWith(MARK) ? BigInt(v.slice(MARK.length)) : v))
}

/** `parse` for what the reader typed: a number that would be written differently (10.0, 1e2, -0)
 * is a TypedNumber. An answer of the API is read with `parse`, so that its numbers can be reckoned
 * with. */
export function parseTyped(text: string): unknown {
  const plain: unknown = JSON.parse(text)
  const marked = text.replace(TOKEN, (token) => {
    const same = kept(token)
    return same !== token || token.startsWith('"') || String(Number(token)) === token ? same : `"${MARK}${token}"`
  })
  if (marked === text) return plain
  return JSON.parse(marked, (_, v: unknown) => {
    if (typeof v !== 'string' || !v.startsWith(MARK)) return v
    const token = v.slice(MARK.length)
    return /^-?\d+$/.test(token) && token !== '-0' ? BigInt(token) : new TypedNumber(token)
  })
}

/** JSON.stringify that writes a BigInt and a TypedNumber as the number they are. */
export function stringify(value: unknown, indent?: number): string {
  let marked = false
  const text = JSON.stringify(
    value,
    (_, v: unknown) => {
      const number = v instanceof TypedNumber ? v.text : v
      if (number === v && typeof v !== 'bigint') return v
      marked = true
      return `${MARK}${number as string | bigint}`
    },
    indent,
  )
  return marked ? text.replace(new RegExp(`"${MARK}(-?\\d[\\d.eE+-]*)"`, 'g'), '$1') : text
}
