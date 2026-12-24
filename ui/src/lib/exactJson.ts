// JSON whose whole numbers keep every digit. JavaScript's numbers hold 53 bits, so JSON.parse
// reads 1234567890123456789 as 1234567890123456800: a run then got other ids than the reader
// typed. Here such a number is a BigInt, which only `stringify` below can write.

const MARK = 'exact-int:3f9c1b:'
// A string (skipped whole, so the digits in it are left alone) or a number.
const TOKEN = /"[^"\\]*(?:\\.[^"\\]*)*"|-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?/g
/** Only a text with a long run of digits, or an exponent of three, needs the second reading. */
const SUSPECT = /\d{16}|[eE]\+?\d{3}/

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

/** JSON.stringify that writes a BigInt as the number it is. */
export function stringify(value: unknown, indent?: number): string {
  let big = false
  const text = JSON.stringify(
    value,
    (_, v: unknown) => {
      if (typeof v !== 'bigint') return v
      big = true
      return `${MARK}${v}`
    },
    indent,
  )
  return big ? text.replace(new RegExp(`"${MARK}(-?\\d+)"`, 'g'), '$1') : text
}
