// JSON whose whole numbers keep every digit. JavaScript's numbers hold 53 bits, so JSON.parse
// reads 1234567890123456789 as 1234567890123456800: a run then got other ids than the reader
// typed. Here such a number is a BigInt, which only `stringify` below can write.
// What a run is given keeps the text of its numbers too: 10.0 is a decimal number to Python, and
// JavaScript would write it as 10. The numbers the console reckons with are plain ones.

const MARK = 'exact-number:3f9c1b:'
// A string (skipped whole, so what is in it is left alone; with its colon it is a key), a bracket
// or a number.
const TOKEN = /"[^"\\]*(?:\\.[^"\\]*)*"(\s*:)?|[[\]{}]|-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?/g
/** Where an answer holds what a run is given: its params and records, and what a parameter offers. */
const GIVEN = /"(?:runtime_params|job_payload|default|choices)"\s*:/
/** Only a text with a long run of digits, or an exponent of three, needs the second reading; or
 * one with a number that JavaScript would write differently, where it holds what a run is given. */
const SUSPECT = /\d{16}|[eE]\+?\d{3}/
const REWRITTEN = /[:,[]\s*(?:-0|-?(?:\d+\.\d*0|\d+(?:\.\d+)?[eE][+-]?\d+))\s*[,}\]]/

/** A number that JavaScript would write differently (10.0, 1e2, -0), as it was written. */
export class TypedNumber {
  readonly text: string
  constructor(text: string) {
    this.text = text
  }
  toString() {
    return this.text
  }
}

/** A value with its number as JavaScript has it, to compare it. */
export const plain = (v: unknown) => (v instanceof TypedNumber ? Number(v.text) : v)

/** `all`: every number keeps its text, not only those a run is given. */
function read(text: string, all: boolean): unknown {
  const first: unknown = JSON.parse(text)
  if (!all && !SUSPECT.test(text) && !(REWRITTEN.test(text) && GIVEN.test(text))) return first
  let depth = 0
  // How deep the key stands whose value is what a run is given: to the next key there, or the end
  // of its object.
  let given = all ? -1 : Infinity
  const marked = text.replace(TOKEN, (token, colon?: string) => {
    if (token === '{' || token === '[') depth++
    else if (token === '}' || token === ']') {
      if (--depth < given) given = Infinity
    } else if (token.startsWith('"')) {
      if (colon && depth <= given) given = GIVEN.test(token) ? depth : Infinity
    } else {
      const n = Number(token)
      const whole = /^-?\d+$/.test(token)
      if (!whole && !Number.isFinite(n)) throw new SyntaxError(`${token} is too large for a number`)
      if ((whole && !Number.isSafeInteger(n)) || (given <= depth && String(n) !== token)) return `"${MARK}${token}"`
    }
    return token
  })
  if (marked === text) return first
  return JSON.parse(marked, (_, v: unknown) => {
    if (typeof v !== 'string' || !v.startsWith(MARK)) return v
    const token = v.slice(MARK.length)
    return /^-?\d+$/.test(token) && token !== '-0' ? BigInt(token) : new TypedNumber(token)
  })
}

/** JSON.parse, with whole numbers past 2^53 as BigInt, and in what a run is given a TypedNumber
 * for each number that would be written differently. Throws what JSON.parse throws. */
export const parse = (text: string): unknown => read(text, false)

/** `parse` for what the reader typed: all of it is what a run is given. */
export const parseTyped = (text: string): unknown => read(text, true)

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
