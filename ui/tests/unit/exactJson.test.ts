import { describe, expect, it } from 'vitest'
import { parse, parseTyped, stringify, TypedNumber } from '../../src/lib/exactJson'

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

  it('keeps a typed number as it was typed, where JavaScript would write another', () => {
    const typed = '{"a":[10.0,1e2,-0.0,-0,1.10,1.5E-3,0.12345678901234567,1234567890123456789],"b":"10.0 \\"1e2\\"","1.10":2.5}'
    expect(stringify(parseTyped(typed))).toBe(typed)
    expect(stringify(parseTyped('[10.0]'), 2)).toBe('[\n  10.0\n]')
    expect(parseTyped('10.0')).toEqual(new TypedNumber('10.0'))
    // The others are plain numbers, and so is every number of an answer.
    expect(parseTyped('[1,-2.5,9007199254740993]')).toEqual([1, -2.5, 9007199254740993n])
    expect(parse('[10.0,1e2]')).toEqual([10, 100])
    expect(() => parseTyped('[1.0,1e999]')).toThrow('1e999 is too large')
    expect(() => parseTyped('[1.0,')).toThrow(SyntaxError)
  })

  it('keeps the numbers of what a run is given as an answer writes them, and no others', () => {
    const given = '{"records":[{"price":10.0,"deep":{"n":1e-07}}],"default":[-0.0],"share":2.0}'
    const answer = `[{"rate":120.0,"job_payload":${given},"after":3.0},{"runtime_params":${given}},{"default":2.0,"rate":4.0,"choices":[1.0]},5.0]`
    const plain = JSON.parse(given) as unknown
    expect(parse(answer)).toEqual([
      { rate: 120, job_payload: parseTyped(given), after: 3 },
      { runtime_params: parseTyped(given) },
      { default: new TypedNumber('2.0'), rate: 4, choices: [new TypedNumber('1.0')] },
      5,
    ])
    expect(parseTyped(given)).not.toEqual(plain)
    // Text that only looks like such a key, or such a number, is left alone.
    for (const text of ['{"note":"\\"default\\": [1.0]","n":[1.0]}', '{"default":"10.0","n":1}', '{"defaults":1.0}']) expect(parse(text)).toEqual(JSON.parse(text))
  })
})
