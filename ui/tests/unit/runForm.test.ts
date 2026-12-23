import { act, renderHook } from '@testing-library/react'
import { describe, expect, it } from 'vitest'
import { PIPELINES } from '../../src/api/mockData'
import { useRunForm } from '../../src/lib/runForm'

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

  it('reads a bool the way the API does', () => {
    const base = PIPELINES.find((x) => x.name === 'customer_sync')!
    const dry = (v: unknown) =>
      renderHook(() => useRunForm(base, { params: { dry_run: v }, rate_limit: null, record_rate_limit: null, reason: null }, true)).result.current.params.dry_run
    expect([dry('false'), dry('0'), dry(false), dry('true'), dry(true)]).toEqual([false, false, false, true, true])
  })
})
