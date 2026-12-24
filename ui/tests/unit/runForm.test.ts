import { act, renderHook } from '@testing-library/react'
import { describe, expect, it } from 'vitest'
import { PIPELINES } from '../../src/api/mockData'
import { describeRecords, useRunForm } from '../../src/lib/runForm'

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

  it('says what will be pushed', () => {
    expect(describeRecords(['a'])).toBe('1 string')
    expect(describeRecords([{ id: 1 }, {}, 'a'])).toBe('2 objects and 1 string')
    expect(describeRecords([null, null, [1], 'a'])).toBe('2 nulls, 1 list and 1 string')
    // Past 2^53 a number is kept as a BigInt; it is still a number to the reader.
    expect(describeRecords([1, 1234567890123456789n])).toBe('2 numbers')
  })
})
