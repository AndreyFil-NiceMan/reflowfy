import { describe, expect, it } from 'vitest'
import { spanRows } from '../../src/lib/spans'
import { span } from './fakeApi'

describe('the rows of a trace', () => {
  it('puts each span under its parent, in the order they began', () => {
    const rows = spanRows([
      span('a', null, 'process_job', 0, 100),
      span('b', 'a', 'destination.send', 10, 80),
      span('c', 'a', 'late sibling', 20, 5),
      span('d', 'b', 'send KafkaDestination', 30, 50),
    ])
    expect(rows.map((r) => [r.span.name, r.depth])).toEqual([
      ['process_job', 0],
      ['destination.send', 1],
      ['send KafkaDestination', 2],
      ['late sibling', 1],
    ])
  })

  it('keeps a span whose parent is not in the answer', () => {
    expect(spanRows([span('x', 'dropped', 'send ApiDestination', 5, 1)]).map((r) => r.depth)).toEqual([0])
  })

  it('says what failed first, and nothing the page says already', () => {
    const [failed, declined, ok] = spanRows([
      span('a', null, 'send', 0, 1, { failed: true, attributes: { job_id: 'j', records: '3', 'exception.type': 'DestinationError' } }),
      span('b', null, 'transform maybe', 1, 1, { attributes: { mode: 'skipped' } }),
      span('c', null, 'dedup', 2, 1),
    ])
    expect([failed.status, failed.attrs]).toEqual(['error', 'DestinationError · records=3'])
    expect(declined.status).toBe('skipped')
    expect(ok.status).toBe('ok')
  })

  it('words a retry, a failed record (counted from 1) and any other event', () => {
    const at = { offset_ms: 1 }
    const [row] = spanRows([
      span('a', null, 'transform', 0, 1, {
        events: [
          { ...at, name: 'retry', attributes: { attempt: '1', max_attempts: '3', error_type: 'TimeoutError', step: 's' } },
          { ...at, name: 'record_failed', attributes: { record_index: '0', error_type: 'KeyError' } },
          { ...at, name: 'other', attributes: { n: '2' } },
        ],
      }),
    ])
    expect(row.events).toEqual(['attempt 1 of 3 failed: TimeoutError', 'record 1 failed: KeyError', 'other n=2'])
  })
})
