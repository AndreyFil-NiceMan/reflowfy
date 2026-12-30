import { act, renderHook } from '@testing-library/react'
import { describe, expect, it } from 'vitest'
import { PIPELINES } from '../../src/api/mockData'
import { parseTyped, stringify, TypedNumber } from '../../src/lib/exactJson'
import { describeRecords, useRunForm } from '../../src/lib/runForm'
import { curlOf, requestOf } from '../../src/lib/runRequest'

describe('useRunForm', () => {
  it('says which params are not copied, but not the two the DLQ adds to its own runs', () => {
    const p = PIPELINES.find((x) => x.name === 'customer_sync')
    const from = {
      params: { tenant: 'apac', region: 'eu', _dlq_source: true, _dlq_job_ids: [7] },
      rate_limit: null,
      record_rate_limit: null,
      reason: null,
    }
    const { result } = renderHook(() => useRunForm(p, from, true))
    expect(result.current.undeclared).toEqual(['region'])
    expect(result.current.params.tenant).toBe('apac')
    expect(result.current.params).not.toHaveProperty('_dlq_source')
  })

  it('gives a pipeline that declares nothing its params as JSON, without the credentials', () => {
    const p = { ...PIPELINES.find((x) => x.name === 'customer_sync')!, parameters: [] }
    const from = { params: { region: 'eu', token: '***', _dlq_source: true }, rate_limit: null, record_rate_limit: null, reason: null }
    const { result } = renderHook(() => useRunForm(p, from, true))
    expect(JSON.parse(result.current.extra!)).toEqual({ region: 'eu' })
    expect(result.current.params).toEqual({ region: 'eu' })
    expect(result.current.undeclared).toEqual(['token'])
    act(() => result.current.setExtra('[1]'))
    expect(result.current.errors.map((e) => e.id)).toEqual(['extra-params'])
    act(() => result.current.setExtra(''))
    expect(result.current.params).toEqual({})
    expect(result.current.errors).toEqual([])
    // The run route refuses what is not declared, so there is nothing to type there.
    expect(renderHook(() => useRunForm(p, from, false)).result.current.extra).toBeNull()
  })

  it('reads a list as JSON or as items between commas, and refuses a broken one', () => {
    const base = PIPELINES.find((x) => x.name === 'customer_sync')!
    const p = { ...base, parameters: [{ name: 'tags', type: 'list' as const, required: false, description: '' }] }
    const { result } = renderHook(() => useRunForm(p, undefined, false))
    const read = (text: string) => {
      act(() => result.current.setValue('tags', text))
      return result.current.errors.length > 0 ? result.current.errors[0].text : result.current.params.tags
    }
    expect(read('["a", 1]')).toEqual(['a', 1])
    expect(read('["a", "b"')).toMatch(/Not a valid JSON list/)
    expect(read('1,2, 3')).toEqual([1, 2, 3])
    expect(read('1,2, ')).toEqual([1, 2])
    expect(read('42')).toEqual([42])
    expect(read('"1", "2"')).toEqual(['1', '2'])
    expect(read('eu, us')).toEqual(['eu', 'us'])
    expect(read('{"a":1},{"b":2}')).toEqual([{ a: 1 }, { b: 2 }])
    expect(read('"a", "b')).toMatch(/Not a valid JSON list/)
    expect(read('{"a":1},{"b"')).toMatch(/Not a valid JSON list/)
    expect(read('a[0], it"s')).toEqual(['a[0]', 'it"s'])
    expect(read('true, 007')).toEqual(['true', '007'])
    expect(read('true, null')).toEqual(['true', 'null'])
    // A column pasted from a sheet, and JSON over several lines.
    expect(read('29282\n29319\r\n29356\n')).toEqual([29282, 29319, 29356])
    expect(read('eu,\nus\n"a, b"\nil')).toEqual(['eu', 'us', 'a, b', 'il'])
    expect(read('{"a":\n1},\n{"b":2}')).toEqual([{ a: 1 }, { b: 2 }])
  })

  it('reads each item of a list on its own: quoted text without its quotes, a number as one', () => {
    const base = PIPELINES.find((x) => x.name === 'customer_sync')!
    const p = { ...base, parameters: [{ name: 'tags', type: 'list' as const, required: false, description: '' }] }
    const { result } = renderHook(() => useRunForm(p, undefined, false))
    const read = (text: string) => {
      act(() => result.current.setValue('tags', text))
      return result.current.errors.length > 0 ? 'refused' : result.current.params.tags
    }
    expect(read('north, "5"')).toEqual(['north', '5'])
    expect(read('"5", north,')).toEqual(['5', 'north'])
    expect(read('5, north, 9007199254740993')).toEqual([5, 'north', 9007199254740993n])
    expect(read('north, "a, b" , "say \\"hi, you\\"", c')).toEqual(['north', 'a, b', 'say "hi, you"', 'c'])
    for (const bad of ['north, "5', 'north, "a, b', '"5, north', 'north, "5" x', 'north, {"a"']) expect(read(bad)).toBe('refused')
  })

  it('sends the numbers of records, lists and objects as they were typed', () => {
    const push = PIPELINES.find((x) => x.kind === 'push')!
    const p = { ...push, parameters: (['list', 'dict'] as const).map((type) => ({ name: type, type, required: false, description: '' })) }
    const { result } = renderHook(() => useRunForm(p, undefined, false))
    act(() => result.current.setRecords('[{"price": 10.0}, 1e2, -0.0]'))
    act(() => result.current.setValue('list', 'a, 1.10'))
    act(() => result.current.setValue('dict', '{"rate": 2.0}'))
    expect(stringify(result.current.params)).toBe('{"list":["a",1.10],"dict":{"rate":2.0},"records":[{"price":10.0},1e2,-0.0]}')
    expect(describeRecords(result.current.parsed!)).toBe('1 object and 2 numbers')
    expect(curlOf(requestOf({ ...p, run_path: '/run' }, result.current, null), false).command).toContain('"price": 10.0')
    // A number alone is no object.
    act(() => result.current.setValue('dict', '2.0'))
    expect(result.current.errors.map((e) => e.id)).toEqual(['p-dict'])
  })

  it('sends a decimal parameter as it was typed', () => {
    const p = { ...PIPELINES[0], kind: 'pull' as const, parameters: [{ name: 'share', type: 'float' as const, required: false, description: '' }] }
    const { result } = renderHook(() => useRunForm(p, undefined, true))
    const sent = (text: string) => {
      act(() => result.current.setValue('share', text))
      return stringify(result.current.params)
    }
    expect(['2.0', '2', ' 0.25 ', '.5', '007'].map(sent)).toEqual(['{"share":2.0}', '{"share":2}', '{"share":0.25}', '{"share":0.5}', '{"share":7}'])
  })

  it('fills every kind of field from a number an earlier run or a default wrote as 2.0', () => {
    const two = new TypedNumber('2.0')
    const field = (type: 'float' | 'int' | 'bool' | 'list', over: object, from?: unknown) => {
      const p = { ...PIPELINES[0], kind: 'pull' as const, parameters: [{ name: 'x', type, required: false, description: '', ...over }] }
      const { result } = renderHook(() => useRunForm(p, from === undefined ? undefined : { params: { x: from }, rate_limit: null, record_rate_limit: null, reason: null }, true))
      return result.current.errors[0]?.text ?? stringify(result.current.params)
    }
    expect(field('float', {}, two)).toBe('{"x":2.0}')
    expect(field('float', { default: two })).toBe('{"x":2.0}')
    expect(field('list', { default: [two, { r: two }] })).toBe('{"x":[2.0,{"r":2.0}]}')
    // To Python these are the int 2, and no.
    expect(field('int', {}, two)).toBe('{"x":2}')
    expect(field('bool', { default: true }, new TypedNumber('0.0'))).toBe('{"x":false}')
    // A choice goes as it was declared, however the run wrote it.
    const choices = [new TypedNumber('1.0'), two]
    expect(field('float', { choices }, two)).toBe('{"x":2.0}')
    expect(field('float', { choices, default: 2 })).toBe('{"x":2.0}')
    expect(field('float', { choices }, 3)).toBe('Pick one of 1.0, 2.0.')
  })

  it('shows a long number whole in the short body', () => {
    const long = `0.${'1'.repeat(90)}`
    const { file } = curlOf({ route: '/run', body: parseTyped(`{"n": ${long}, "tags": "${'x'.repeat(3000)}"}`) }, false)
    expect(file!.brief).toContain(`"n": ${long}`)
  })

  it('refuses a number too large to send', () => {
    const push = PIPELINES.find((x) => x.kind === 'push')!
    const { result } = renderHook(() => useRunForm(push, undefined, false))
    act(() => result.current.setRecords('[{"total": 1e400}]'))
    expect(result.current.errors[0].text).toContain('1e400 is too large')
    const p = { ...push, kind: 'pull' as const, parameters: [{ name: 'half', type: 'float' as const, required: false, description: '' }] }
    const float = renderHook(() => useRunForm(p, undefined, false)).result
    act(() => float.current.setValue('half', '1e400'))
    expect(float.current.errors[0].text).toBe('Enter a number, e.g. 2.5.')
  })

  it('reads a bool the way the API does', () => {
    const base = PIPELINES.find((x) => x.name === 'customer_sync')!
    const dry = (v: unknown) =>
      renderHook(() => useRunForm(base, { params: { dry_run: v }, rate_limit: null, record_rate_limit: null, reason: null }, true)).result.current.params.dry_run
    expect([dry('false'), dry('0'), dry(false), dry('true'), dry(true)]).toEqual([false, false, false, true, true])
  })

  it('reads records of any JSON value, and straightens only the quotes around strings', () => {
    const p = PIPELINES.find((x) => x.name === 'order_enrichment')
    const { result } = renderHook(() => useRunForm(p, undefined, false))
    const read = (text: string) => {
      act(() => result.current.setRecords(text))
      return result.current.parsed
    }
    expect(read('["a", 7, null, {"id": 1}]')).toEqual(['a', 7, null, { id: 1 }])
    expect(read('["say “hi”", “b”]')).toEqual(['say “hi”', 'b'])
    expect(read('[{“id”: “x”}]')).toEqual([{ id: 'x' }])
    expect(read('["a" "b"]')).toBeNull()
  })

  describe('what an earlier run gave as empty', () => {
    const base = PIPELINES.find((x) => x.name === 'customer_sync')!
    const p = { ...base, parameters: [
      { name: 'word', type: 'str' as const, required: false, description: '', default: 'ok' },
      { name: 'top', type: 'int' as const, required: false, description: '', default: 5 },
      { name: 'loud', type: 'bool' as const, required: false, description: '', default: true },
      { name: 'who', type: 'str' as const, required: true, description: '' },
    ] }
    const copy = (params: Record<string, unknown>, later: boolean) =>
      renderHook(() => useRunForm(p, { params, rate_limit: null, record_rate_limit: null, reason: null }, later)).result

    it('is given again until it is changed, and is no missing value', () => {
      for (const word of ['', ' ']) {
        const form = copy({ word, who: word }, false)
        expect(form.current.params).toMatchObject({ word, who: word })
        expect(form.current.errors).toEqual([])
        expect(form.current.empties).toMatchObject({ word: word ? 'Blank text' : 'Empty text' })
      }
      const form = copy({ word: '', who: 'me' }, false)
      act(() => form.current.setValue('word', ''))
      expect(form.current.params).not.toHaveProperty('word')
      expect(form.current.empties).toEqual({})
    })

    it('is null only where null can be sent, and says so where it cannot', () => {
      const nulls = { word: null, top: null, loud: null, who: 'me' }
      expect(copy(nulls, true).current.params).toEqual(nulls)
      const now = copy(nulls, false).current
      expect(now.params).toEqual({ word: 'ok', top: 5, loud: true, who: 'me' })
      expect(Object.keys(now.notes)).toEqual(['p-word', 'p-top', 'p-loud'])
    })
  })

  it('keeps each choice as it was declared, whatever the first one is', () => {
    const base = PIPELINES.find((x) => x.name === 'customer_sync')!
    const values = (type: 'str' | 'int' | 'bool', choices: unknown[], from: unknown) => {
      const p = { ...base, parameters: [{ name: 'level', type, required: false, description: '', default: choices[0], choices }] }
      const { result } = renderHook(() => useRunForm(p, { params: { level: from }, rate_limit: null, record_rate_limit: null, reason: null }, true))
      return result.current.errors[0]?.text ?? result.current.params.level
    }
    expect([1, '1', 'auto', true].map((v) => values('str', ['auto', 1, '1', true], v))).toEqual([1, '1', 'auto', true])
    expect(values('int', [1, 2, 'auto'], 'auto')).toBe('auto')
    expect(['warn', false, undefined].map((v) => values('bool', [true, false, 'warn'], v))).toEqual(['warn', false, true])
    expect(values('str', ['auto', 1, '1', ''], 7)).toBe('Pick one of auto, 1, "1", "".')
    // The API reads a queued "2" as the choice 2.
    expect(values('int', [1, 2], '2')).toBe(2)
  })

  it('takes a limit as a plain number that reads as it was typed', () => {
    const { result } = renderHook(() => useRunForm(PIPELINES[0], undefined, false))
    const read = (text: string) => {
      act(() => result.current.setRate(text))
      return result.current.errors.some((e) => e.id === 'rate') ? 'refused' : result.current.options.rate_limit
    }
    expect(['30', ' 0.5 ', '.5', '0', '33.333333333333336', ''].map(read)).toEqual([30, 0.5, 0.5, 0, 33.333333333333336, null])
    for (const bad of ['0x10', '1e-320', '1e300', '9'.repeat(300), '0.0001', '-1', 'abc', 'Infinity', '1,000']) expect(read(bad)).toBe('refused')
  })

  it('says what will be pushed', () => {
    expect(describeRecords(['a'])).toBe('1 string')
    expect(describeRecords([{ id: 1 }, {}, 'a'])).toBe('2 objects and 1 string')
    expect(describeRecords([null, null, [1], 'a'])).toBe('2 nulls, 1 list and 1 string')
    // Past 2^53 a number is kept as a BigInt; it is still a number to the reader.
    expect(describeRecords([1, 1234567890123456789n])).toBe('2 numbers')
  })
})
