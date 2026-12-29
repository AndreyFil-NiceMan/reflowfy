// What the job panel lists: the attempts of a job, and the steps of one attempt. The steps come
// from the job row's stats and, where the attempt's trace was kept, from its spans, which add
// each destination's own send and what was retried. When each step began, how long it took and which
// one failed is also on the row (its timeline), which a job of an older worker does not have.
import type { SpanEvent, TraceRef, TraceSpan } from '../api/schema'
import type { Job, Pipeline, StepStat } from '../api/types'
import { bareName, systemNamed } from './connectors'
import { num, plural } from './format'

export interface Attempt {
  key: string
  label: string
  /** The row whose own run this is; null: only its error, its time and its trace are known. */
  own: Job | null
  failed: boolean
  error: { type: string; message: string } | null
  at: string | null
  trace_id: string | null
  /** What came of a failed attempt that was not the last; null too for one that only its trace
   * names (`ranAgain`). */
  next: string | null
}

/** The row's stats and error are still those of the attempt before, which failed: this one saves its
 * own when it ends. A job sent in slices has no error between them, and its stats add up. */
export const underWay = (j: Job) => j.state === 'running' && j.error_type !== null

/** Who started the job again after an attempt no row names, from the `outcome` on its trace. */
export function ranAgain(outcome: string | undefined): string {
  if (outcome === 'retry_scheduled') return 'Retried by job_retry.'
  if (outcome === 'failed') return 'Run again with “Retry failed jobs”.'
  return 'The job ran again after this.'
}

/** Whether the last entry of the error history is the run the row itself describes. */
function endsWithOwn(j: Job): boolean {
  const last = j.stats.error_history.at(-1)
  if (!last) return false
  if (j.state === 'failed') return last.type === j.error_type
  return j.stats.retry_scheduled && j.state !== 'running'
}

/** Every attempt known of, newest first. `rows`: the job as it is now, or each finished run the
 * history holds, newest first. `traces`: the job's kept traces; one that no row names is of an attempt
 * from before "Retry failed jobs", which clears the row. */
export function attemptsOf(rows: Job[], traces: TraceRef[] = []): Attempt[] {
  const found: Attempt[] = []
  let before = 0
  for (const job of [...rows].reverse()) {
    const own = endsWithOwn(job)
    const earlier = own ? job.stats.error_history.slice(0, -1) : job.stats.error_history
    // The history holds the last few errors only; the retry count says how many there were.
    const made = job.stats.retry_count + (own && job.state !== 'failed' ? 0 : 1)
    const number = before + Math.max(made, earlier.length + 1)
    earlier.forEach((h, i) => {
      const n = number - earlier.length + i
      found.push({
        key: `${n}`,
        label: `Attempt ${n}`,
        own: null,
        failed: true,
        error: { type: h.type, message: h.message },
        at: h.at || null,
        trace_id: h.trace_id,
        next: `Retried as attempt ${n + 1}.`,
      })
    })
    found.push({
      key: `${number}`,
      label: `Attempt ${number}`,
      own: job,
      failed: job.error_type !== null,
      error: job.error_type && !underWay(job) ? { type: job.error_type, message: job.error_message ?? '' } : null,
      at: job.updated_at || null,
      trace_id: underWay(job) ? null : job.stats.trace_id,
      next: job !== rows[0] ? `Retried as attempt ${number + 1}.` : null,
    })
    before = number
  }
  const newest = found.reverse()
  newest[0].label += ', last'
  const known = new Set(newest.map((a) => a.trace_id))
  const unnamed = traces.filter((t) => !known.has(t.trace_id))
  // A finished run whose row names no trace (an older worker's): the newest one is its own.
  if (newest[0].trace_id === null && ['completed', 'failed', 'deduplicated'].includes(rows[0].state)) newest[0].trace_id = unnamed.shift()?.trace_id ?? null
  return [
    ...newest,
    ...unnamed.map((t, i) => ({
      key: t.trace_id,
      // They come newest first; when each ran is only in its trace.
      label: `Earlier attempt${unnamed.length > 1 ? ` ${unnamed.length - i}` : ''}${t.error_type ? ` · ${t.error_type}` : ''}`,
      own: null,
      failed: t.error_type !== null,
      error: t.error_type ? { type: t.error_type, message: '' } : null,
      at: null,
      trace_id: t.trace_id,
      next: null,
    })),
  ]
}

/** What became of the records a job fetched, in the words of its state. A failed send counts
 * none: what arrived is not known. */
export function recordsOf({ state, stats: s }: Job): string[] {
  const left = s.records_left ?? null
  return [
    `${num(s.records_fetched)} fetched`,
    s.records_skipped > 0 && `${num(s.records_skipped)} skipped`,
    (s.records_failed ?? 0) > 0 && `${num(s.records_failed ?? 0)} failed and set aside`,
    s.records_deduplicated > 0 && `${num(s.records_deduplicated)} already sent`,
    (s.records_sent > 0 || state === 'completed') && `${num(s.records_sent)} sent`,
    state === 'cancelled'
      ? // Only a job with more to send is stopped by the end of its run.
        left !== null ? `${num(left)} not sent` : s.records_sent > 0 ? 'the rest not sent' : 'none sent'
      : left !== null && `${num(left)} to send`,
  ].filter((x) => x !== false)
}

/** "1 of 2 destinations failed": those the job could do without; null when none did. */
export function optionalFailed({ stats: s }: Job): string | null {
  const failed = s.destinations_failed_optional ?? 0
  return failed > 0 ? `${num(failed)} of ${num(s.destinations ?? failed)} destinations failed` : null
}

type Kind = 'fetch' | 'check' | 'transform' | 'route' | 'dedup' | 'health' | 'send'

export interface StepRow {
  key: string
  name: string
  records_in: number | null
  records_out: number | null
  /** Where the bar begins, and how long it is; null: not known. */
  start: number | null
  ms: number | null
  status: 'ok' | 'failed' | 'declined' | 'not-run'
  tag: string | null
  warn: boolean
  details: [string, string][]
  /** Each destination's own send, when there were several. */
  sends: { key: string; name: string; records: number | null; start: number; ms: number; failed: boolean }[]
}

interface Found {
  kind: Kind
  name: string
  stat?: StepStat
  span?: TraceSpan
}

const ORDER: Kind[] = ['fetch', 'check', 'transform', 'route', 'dedup', 'health', 'send']

/** Connectors that read otherwise in the name of a step than by themselves. */
const IN_A_STEP: Record<string, string> = {
  sql: 'SQL',
  api: 'API',
  console: 'the console',
  pipeline: 'a pipeline',
  id_based_api: 'API',
  idbasedapi: 'API',
}

/** `sql`, `SqlSource` → SQL; a class of the project's own keeps its name. */
function system(type: string): string {
  return IN_A_STEP[bareName(type)] ?? systemNamed(type) ?? type
}

function fetchName(type: string | undefined): string {
  if (!type) return 'Fetch'
  return /^static(source)?$/i.test(type) ? 'Read the job’s records' : `Fetch from ${system(type)}`
}

const sendName = (types: string | null | undefined) =>
  types ? `Send to ${[...new Set(types.split(',').map((t) => system(t.trim())))].join(', ')}` : 'Send'

const HEALTH = 'Check the destination'

function kindOf(span: TraceSpan): { kind: Kind; name: string } {
  const [first, ...rest] = span.name.split(' ')
  const name = rest.join(' ')
  if (first === 'source.fetch') return { kind: 'fetch', name: '' }
  if (first === 'dedup') return { kind: 'dedup', name: '' }
  if (first === 'destination.health_check') return { kind: 'health', name: HEALTH }
  if (first === 'destination.send') return { kind: 'send', name: '' }
  if (first === 'record_type.validate') return { kind: 'check', name: 'record_type' }
  if (first === 'route') return { kind: 'route', name }
  return { kind: 'transform', name: first === 'transform' ? name : span.name }
}

/** `told`: the timeline or the trace says which steps ran. */
function fromStats(job: Job, told: boolean): Found[] {
  const s = job.stats
  const steps = s.steps.map((stat): Found => ({ kind: stat.mode === 'route' ? 'route' : stat.mode === 'validate' ? 'check' : 'transform', name: stat.name, stat }))
  const ran = s.records_fetched > 0 || steps.length > 0 || job.state === 'completed' || job.state === 'deduplicated'
  return [
    ...(ran ? [{ kind: 'fetch' as const, name: '' }] : []),
    ...steps,
    ...(s.records_deduplicated > 0 ? [{ kind: 'dedup' as const, name: '' }] : []),
    ...(!told && job.state === 'failed' && failedHealth(job) ? [{ kind: 'health' as const, name: HEALTH }] : []),
    ...(s.records_sent > 0 || s.send_ms !== null || (!told && failedSend(job)) ? [{ kind: 'send' as const, name: '' }] : []),
  ]
}

const count = (span: TraceSpan | undefined, name: string) => {
  const value = span?.attributes[name]
  return value === undefined ? null : Number(value)
}

function modeText(mode: string | undefined, concurrency: number | null): string | null {
  switch (mode) {
    case 'per_record':
      return concurrency ? `one record at a time, ${concurrency} at once` : 'one record at a time'
    case 'sync':
    case 'batch':
      return 'the whole batch at once'
    case 'async':
      return 'the whole batch at once, async'
    case 'validate':
      return 'each record checked against record_type'
    case 'route':
      return concurrency ? `a destination chosen per record, ${concurrency} at once` : 'a destination chosen per record'
    default:
      return null
  }
}

/** Shown in words elsewhere in the row. */
const SAID = new Set([
  'mode', 'concurrency', 'records', 'records_in', 'records_out', 'records_skipped', 'records_deduplicated',
  'source', 'destination', 'destinations', 'topic', 'host', 'target_pipeline', 'exception.type',
])

const targetOf = (span: TraceSpan) => span.attributes.topic ?? span.attributes.host ?? span.attributes.target_pipeline

function eventText(e: SpanEvent): [string, string] {
  const { error_type, attempt, max_attempts, record_index } = e.attributes
  if (e.name === 'retry') return ['Retried', `attempt ${attempt} of ${max_attempts} failed: ${error_type}`]
  if (e.name === 'record_failed') return ['Failed', `record ${Number(record_index) + 1}: ${error_type}`]
  return [e.name, Object.entries(e.attributes).map(([k, v]) => `${k}=${v}`).join(' ')]
}

const retriesOf = (job: Job, f: Found) =>
  Object.entries(job.stats.step_retries)
    .filter(([step]) => (f.kind === 'fetch' ? step.startsWith('source:') : f.kind === 'send' ? step.startsWith('destination:') : step === f.name))
    .reduce((total, [, n]) => total + n, 0)

/** The row's timeline, read as the spans a kept trace would hold. */
function timelineSpans(job: Job): TraceSpan[] {
  return job.stats.timeline.map((t, i) => ({
    span_id: `timeline ${i}`,
    parent_span_id: null,
    name: t.step,
    service: 'worker',
    started_at: job.created_at,
    offset_ms: t.start_ms,
    duration_ms: t.duration_ms,
    failed: t.failed,
    attributes: Object.fromEntries(
      Object.entries({ mode: t.mode, records_in: t.records_in, records_out: t.records_out }).flatMap(([k, v]) => (v === null ? [] : [[k, String(v)]])),
    ),
    events: [],
  }))
}

/** A trace, with the step its row says failed. A step the time limit ended is only "stopped" in
 * the trace, and one that never returned is not in it. */
function withFailedStep(spans: TraceSpan[], job: Job): TraceSpan[] {
  const last = timelineSpans(job).at(-1)
  if (!last?.failed) return spans
  const root = spans.find((s) => s.name === 'process_job')
  const traced = spans.filter((s) => s.name === last.name && s.parent_span_id === (root?.span_id ?? null))
  const ran = job.stats.timeline.filter((t) => t.step === last.name).length
  const same = traced.length < ran ? undefined : traced.at(-1)
  if (!same) return [...spans, { ...last, parent_span_id: root?.span_id ?? null }]
  return spans.map((s) => (s === same ? { ...s, failed: true } : s))
}

/** Two runs of one step as one: it began with the first and took the time of both. */
const bothRuns = (a: TraceSpan, b: TraceSpan): TraceSpan => ({
  ...a,
  duration_ms: a.duration_ms + b.duration_ms,
  failed: a.failed || b.failed,
  attributes: { ...a.attributes, ...b.attributes },
  events: [...a.events, ...b.events],
})

/** For a row that does not say which step failed: these come from the send, or from the health
 * check before it, which has a type of its own (up to 1.2.0 only its message names it). */
const SEND_ERRORS = new Set(['DestinationError', 'PermanentDestinationError'])
const failedHealth = (job: Job) =>
  job.error_type === 'DestinationUnhealthy' || (job.error_message?.startsWith('Destination health check failed') ?? false)
const failedSend = (job: Job) => job.state === 'failed' && SEND_ERRORS.has(job.error_type ?? '') && !failedHealth(job)

/** `left`: the records the steps before the duplicate check let through. */
function toRow(f: Found, index: number, job: Job | null, spans: TraceSpan[], left: number | null): StepRow {
  const { kind, stat, span } = f
  const s = job?.stats
  const sends = kind === 'send' && span ? spans.filter((x) => x.parent_span_id === span.span_id) : []
  const deduplicated = s?.records_deduplicated ?? 0
  const failed = span ? span.failed : kind === 'health' || (kind === 'send' && spans.length === 0 && job !== null && failedSend(job))
  const [records_in, records_out] = {
    fetch: () => [null, count(span, 'records_out') ?? s?.records_fetched ?? null],
    dedup: () => {
      const into = count(span, 'records_in') ?? left
      return [into, count(span, 'records_out') ?? (into === null ? null : into - (count(span, 'records_deduplicated') ?? deduplicated))]
    },
    // A failed job counts none as sent, which says nothing of what its send was given. The trace
    // of a job sent in slices holds the last one alone.
    send: () => [null, (failed ? null : s?.records_sent) || (count(span, 'records') ?? (failed ? null : (s?.records_sent ?? null)))],
  }[kind as 'fetch' | 'dedup' | 'send']?.() ?? [stat?.records_in ?? count(span, 'records_in'), stat?.records_out ?? count(span, 'records_out')]

  const mode = stat?.mode ?? (kind === 'route' ? 'route' : kind === 'check' ? 'validate' : span?.attributes.mode)
  const declined = mode === 'skipped'
  const reasons = Object.entries(stat?.skip_reasons ?? {})
  const skipped = reasons.reduce((total, [, n]) => total + n, 0) || (count(span, 'records_skipped') ?? 0)
  const events = [span, ...sends].flatMap((x) => x?.events ?? []).map(eventText)
  const retries = (job && retriesOf(job, f)) || events.filter(([k]) => k === 'Retried').length
  const dropped = kind === 'dedup' ? (count(span, 'records_deduplicated') ?? deduplicated) : 0

  const lost = kind === 'send' && job ? optionalFailed(job) : null
  const chosen = count(span, 'destinations') ?? s?.destinations ?? null

  const details: [string, string][] = []
  const add = (label: string, text: string | null | undefined) => text && details.push([label, text])
  if (kind === 'fetch') add('Reads', job?.source?.slice)
  if (declined) add('Why', 'should_apply_transformation said no')
  else add('Runs', modeText(mode, stat?.concurrency ?? count(span, 'concurrency')))
  if (kind === 'route') add('Chose', chosen === null ? null : plural(chosen, 'destination'))
  if (sends.length === 1) add('To', targetOf(sends[0]))
  else if (sends.length === 0 && span) add('To', targetOf(span))
  if (kind === 'send' && sends.length === 0 && s?.destinations) add('To', plural(s.destinations, 'destination'))
  add('Failed', lost && `${lost}: optional, so the job went on without`)
  if (failed) add('Error', span?.attributes['exception.type'] ?? job?.error_type)
  if (dropped > 0) add(`Dropped ${num(dropped)}`, 'already sent by another job')
  for (const [reason, n] of reasons) add(`Skipped ${num(n)}`, reason)
  for (const [label, text] of events) add(label, text)
  if (retries > 0 && !events.some(([k]) => k === 'Retried')) add('Retried', `${plural(retries, 'time')}; the reasons are in the logs`)
  for (const [k, v] of Object.entries(span?.attributes ?? {})) if (!SAID.has(k)) add(k, v)

  const tags = [
    failed && 'Failed here',
    declined && 'Not applied',
    skipped > 0 && `${num(skipped)} skipped`,
    dropped > 0 && `${num(dropped)} already sent`,
    retries > 0 && plural(retries, 'retry', 'retries'),
    lost,
  ].filter((t) => t !== false && t !== null)
  return {
    key: `${index} ${kind} ${f.name}`,
    name: kind === 'fetch' ? fetchName(span?.attributes.source ?? job?.source?.type) : kind === 'dedup' ? 'Remove duplicates' : kind === 'send' ? sendName(span?.attributes.destination ?? s?.destination_type) : kind === 'check' ? 'Check records' : f.name,
    records_in,
    records_out,
    start: span?.offset_ms ?? null,
    ms: span?.duration_ms ?? stat?.duration_ms ?? (kind === 'send' ? (s?.send_ms ?? null) : null),
    status: failed ? 'failed' : declined ? 'declined' : 'ok',
    tag: tags.join(' · ') || null,
    warn: !failed && (retries > 0 || lost !== null),
    details,
    sends:
      sends.length < 2
        ? []
        : sends.map((x) => ({
            key: x.span_id,
            name: targetOf(x) ?? x.name.replace(/^send /, ''),
            records: count(x, 'records'),
            start: x.offset_ms,
            ms: x.duration_ms,
            failed: x.failed,
          })),
  }
}

/** The steps of an attempt, in the order they ran, and the time their bars are drawn over.
 * `own`: the row holding its stats; `spans`: its trace. Either may be missing. */
export function jobSteps(own: Job | null, spans: TraceSpan[] | null, pipeline?: Pipeline): { rows: StepRow[]; total: number; timed: boolean } {
  const job = own && !underWay(own) ? own : null
  // A trace made with REFLOWFY_TRACE_STEPS=false holds its root alone.
  const traced = spans?.some((s) => s.name !== 'process_job') ? spans : null
  const all = traced ? (job ? withFailedStep(traced, job) : traced) : job ? timelineSpans(job) : []
  const root = all.find((s) => s.name === 'process_job')
  const known = new Set<string | null>(all.map((s) => s.span_id))
  const found: Found[] = job ? fromStats(job, all.length > 0) : []
  const ran = new Map<string, number>()
  // A parked job is sent in several runs: its stats add them up, its trace is the last one's.
  for (const span of all) {
    // One under another step is shown there; one whose parent was dropped from a long trace, here.
    if (span === root || (span.parent_span_id !== root?.span_id && known.has(span.parent_span_id))) continue
    const { kind, name } = kindOf(span)
    if (kind === 'health' && !span.failed) continue
    // A step may have been declined for some slices: that and its runs are two entries.
    const declined = span.attributes.mode === 'skipped'
    const alike = found.filter((f) => f.kind === kind && f.name === name && (!f.stat || (f.stat.mode === 'skipped') === declined))
    const same = alike.find((f) => !f.span)
    // A job cut into slices for its record rate may run its chain more than once; its stats have
    // one entry per step of the chain. A failed job has none: its steps are listed as they ran.
    const chain = alike.filter((f) => f.stat)
    const run = `${span.name} ${declined}`
    const again = chain[(ran.get(run) ?? 0) % chain.length]
    ran.set(run, (ran.get(run) ?? 0) + 1)
    if (same) same.span = span
    else if (again?.span) again.span = bothRuns(again.span, span)
    else found.push({ kind, name, span })
  }
  found.sort((a, b) => ORDER.indexOf(a.kind) - ORDER.indexOf(b.kind))
  const last = job?.stats.steps.at(-1)
  const left = last ? last.records_out : (job?.stats.records_fetched ?? null)
  const rows = found.map((f, i) => toRow(f, i, job, all, left))

  // Which steps never ran is known only once it is known which one failed.
  if (rows.some((r) => r.status === 'failed') && !found.some((f) => f.kind === 'send')) {
    // By count, since a chain may list one step twice.
    const listed = found.map((f) => f.name)
    const missing = (pipeline?.transformations ?? []).map((t) => t.name).filter((name) => {
      const at = listed.indexOf(name)
      if (at >= 0) listed.splice(at, 1)
      return at < 0
    })
    for (const name of [...missing, sendName(pipeline?.destination.type)])
      rows.push({ key: `not-run ${name}`, name, records_in: null, records_out: null, start: null, ms: null, status: 'not-run', tag: 'Did not run', warn: false, details: [], sends: [] })
  }

  const timed = rows.some((r) => r.start !== null)
  if (timed) return { rows, total: Math.max(1, ...all.map((s) => s.offset_ms + s.duration_ms)), timed }
  // No start times: one after the other, as they ran.
  let at = 0
  for (const r of rows) {
    if (r.ms === null) continue
    r.start = at
    at += r.ms
  }
  return { rows, total: Math.max(1, at), timed }
}
