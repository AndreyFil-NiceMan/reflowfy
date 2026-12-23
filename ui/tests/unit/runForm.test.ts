import { renderHook } from '@testing-library/react'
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
})
