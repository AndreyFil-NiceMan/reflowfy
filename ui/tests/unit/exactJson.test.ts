import { describe, expect, it } from 'vitest'
import { parse, stringify } from '../../src/lib/exactJson'

describe('exactJson', () => {
  it.each([
    '{"id":1234567890123456789,"text":"12345678901234567890 \\"9007199254740993\\" \\\\"}',
    '[-9007199254740993,9007199254740991,[{"deep":123456789012345678901234567890}]]',
    `[${'9'.repeat(400)}]`,
    '{"9007199254740993":1.5,"b":null,"c":true}',
  ])('writes back the digits it read: %s', (text) => {
    expect(stringify(parse(text))).toBe(text)
  })

  it('reads every other text as JSON.parse does', () => {
    for (const text of ['{"a":[1,2.5,"x"],"e":1e2}', '0.12345678901234567', '"9007199254740993"', '1e+100']) expect(parse(text)).toEqual(JSON.parse(text))
    expect(stringify({ a: [1] }, 2)).toBe(JSON.stringify({ a: [1] }, null, 2))
    expect(() => parse('[1,')).toThrow(SyntaxError)
    expect(() => parse('[1e999]')).toThrow('1e999 is too large')
  })
})
