// What a run is started with, as a form holds it: the parameters a pipeline declares, the records
// of a push pipeline, both limits, the reason and the time. The run panel and the DLQ's side panel
// share it. Fields and their errors go by the id of their input (`p-<name>` for a parameter), so a
// parameter called `reason` is not the run's reason.
import { useMemo, useState } from 'react'
import type { FoundRecords } from '../api/schema'
import type { Pipeline, PipelineParameter, RunOptions } from '../api/types'
import { parse, stringify } from './exactJson'
import { num, plural } from './format'

export type Values = Record<string, string | boolean>

/** An earlier run, or a queued one, to fill the form from. */
export interface Prefill {
  params: Record<string, unknown>
  rate_limit: number | null
  record_rate_limit: number | null
  reason: string | null
}

export interface FieldError {
  id: string
  label: string
  text: string
}

export const REASON_MAX = 500

/** A value as its field shows it: lists and objects as the JSON the field reads back. */
export const asText = (v: unknown) => (typeof v === 'object' && v !== null ? stringify(v) : String(v))

/** Whether the manager put `***` in place of a credential somewhere in it (or in the URL it is):
 * the run's own value is not to be had, and the mask must not be sent as one. */
export function masked(v: unknown): boolean {
  if (typeof v === 'string') return v === '***' || (v.includes('://') && /:\*\*\*@|=\*\*\*(&|#|\s|$)/.test(v))
  return typeof v === 'object' && v !== null && Object.values(v).some(masked)
}

/** As the API reads one: a run queued over it may say "false". */
const asBool = (v: unknown) => (typeof v === 'string' ? !['false', 'f', 'no', 'n', 'off', '0', ''].includes(v.trim().toLowerCase()) : Boolean(v))

/** Whether an earlier run's value can stand in this field (the parameter may have changed since). */
const fits = (x: PipelineParameter, v: unknown) => v !== undefined && v !== null && (typeof v !== 'object' || x.type === 'list' || x.type === 'dict')

/** An optional bool without a default is None until it is given, which is not false: its field has
 * a third answer, the empty one. */
export const unsetBool = (x: PipelineParameter) => x.type === 'bool' && !x.required && x.default === undefined

const boolField = (x: PipelineParameter, v: unknown): string | boolean => (unsetBool(x) ? (v === undefined ? '' : String(asBool(v))) : asBool(v))

export function initialValues(p: Pipeline, from: Record<string, unknown> | undefined): Values {
  const v: Values = {}
  for (const x of p.parameters) {
    const prior = from?.[x.name]
    if (masked(prior)) v[x.name] = x.type === 'bool' ? boolField(x, x.default) : ''
    else if (fits(x, prior)) v[x.name] = x.type === 'bool' ? boolField(x, prior) : asText(prior)
    else if (x.type === 'bool') v[x.name] = boolField(x, x.default)
    else v[x.name] = x.default === undefined || masked(x.default) ? '' : asText(x.default)
  }
  return v
}

/** The records of an earlier run, or why there are none to copy. A run keeps only their count; a
 * queued one keeps them. */
function initialRecords(records: unknown): { text: string; note: string | null } {
  if (Array.isArray(records)) {
    if (masked(records)) return { text: '', note: 'These records held credentials, which are masked here. Paste them again.' }
    return { text: stringify(records, 2), note: null }
  }
  const count = isObject(records) ? (records as { count?: unknown }).count : undefined
  if (typeof count !== 'number') return { text: '', note: null }
  return { text: '', note: `That run pushed ${plural(count, 'record')}. Only their number is kept, so paste the records again.` }
}

function parseJson(s: string): unknown {
  try {
    return parse(s)
  } catch {
    return undefined
  }
}

const isObject = (v: unknown) => typeof v === 'object' && v !== null && !Array.isArray(v)

function parameterError(x: PipelineParameter, v: string | boolean | undefined): string | null {
  if (x.type === 'bool') return null
  const s = String(v ?? '').trim()
  if (!s) return x.required ? `${x.name} is required.` : null
  if (x.choices && !x.choices.includes(s)) return `Pick one of ${x.choices.join(', ')}.`
  if (x.type === 'int' && !/^-?\d+$/.test(s)) return 'Enter a whole number, e.g. 5000.'
  if (x.type === 'float' && !Number.isFinite(Number(s))) return 'Enter a number, e.g. 2.5.'
  if (x.type === 'dict' && !isObject(parseJson(s))) return 'Enter a JSON object, e.g. {"region": "eu"}.'
  if (x.type === 'list' && /^["[{]/.test(s) && !readItems(s)) return 'Not a valid JSON list, e.g. ["a", "b"].'
  return null
}

/** The items of a list field that is written as JSON, brackets or not; null for words. */
function readItems(s: string): unknown[] | null {
  const list = parseJson(s)
  if (Array.isArray(list)) return list
  const items = parseJson(`[${s.replace(/,\s*$/, '')}]`)
  if (!Array.isArray(items)) return null
  return items.every((x) => ['number', 'bigint', 'string', 'object'].includes(typeof x) && x !== null) ? items : null
}

/** What a list field holds: a JSON list, or its items with commas between them. Numbers are
 * numbers and quoted text is text, as in JSON; anything else is words. */
function readList(s: string): unknown[] {
  return readItems(s) ?? s.split(',').map((w) => w.trim()).filter(Boolean)
}

/** JSON whose strings are in curly quotes, as phones and word processors type them, with straight
 * ones. A string that is in straight quotes keeps whatever it holds. */
const straightQuotes = (s: string) =>
  s.replace(/"(?:[^"\\]|\\.)*"|[“”„]([^"“”„]*)[“”„]/g, (all, inner?: string) => (inner === undefined ? all : `"${inner}"`))

/** The pushed records: a JSON list of any values, as the framework takes them. */
function readRecords(text: string): { records: unknown[] | null; error: string | null } {
  const no = (error: string) => ({ records: null, error })
  if (!text.trim()) return no('Paste the records to push: a JSON list of objects or strings.')
  let j: unknown
  try {
    j = parse(text)
  } catch (e) {
    j = parseJson(straightQuotes(text))
    if (j === undefined) return no(`Not valid JSON: ${(e as Error).message}`)
  }
  if (!Array.isArray(j)) return no('records must be a JSON list, e.g. [{"order_id": "…"}] or ["…", "…"].')
  if (j.length === 0) return no('records is empty: the API rejects an empty list.')
  return { records: j, error: null }
}

/** What will be pushed, in words: "3 strings", or "2 objects and 1 string" when they are mixed. */
export function describeRecords(records: unknown[]): string {
  const counts = new Map<string, number>()
  for (const r of records) {
    const kind = r === null ? 'null' : Array.isArray(r) ? 'list' : typeof r === 'bigint' ? 'number' : typeof r
    counts.set(kind, (counts.get(kind) ?? 0) + 1)
  }
  const parts = [...counts].map(([k, n]) => `${num(n)} ${k}${n === 1 ? '' : 's'}`)
  return parts.join(', ').replace(/, ([^,]*)$/, ' and $1')
}

function coerce(x: PipelineParameter, v: string | boolean): unknown {
  if (x.type === 'bool') return asBool(v)
  if (x.type === 'int') {
    const n = Number(v)
    return Number.isSafeInteger(n) ? n : /^\s*-?\d+\s*$/.test(String(v)) ? BigInt(String(v)) : n
  }
  if (x.type === 'float') return Number(v)
  if (x.type === 'list') return readList(String(v).trim())
  if (x.type === 'dict') return parseJson(String(v))
  return v
}

/** A limit as typed: null when empty (the pipeline's own), or why it is not one. */
function readLimit(text: string, unit: 'jobs' | 'records'): { value: number | null; error: string | null } {
  const s = text.trim()
  if (!s) return { value: null, error: null }
  const n = Number(s)
  if (!Number.isFinite(n) || n < 0) return { value: null, error: `Enter a number of ${unit} per minute, 0 for no limit, or leave it empty.` }
  return { value: n, error: null }
}

/** An hour from now as a datetime-local input holds it: local time, to the minute. */
function inAnHour(): string {
  const d = new Date(Date.now() + 3_600_000)
  return new Date(d.getTime() - d.getTimezoneOffset() * 60_000).toISOString().slice(0, 16)
}

/** What the reader changed. Only that is kept, over what the pipeline and the earlier run say, so
 * params that arrive late (a live run's come with its /stats) fill the rest and wipe nothing. */
interface Typed {
  values: Values
  records?: string
  found?: FoundRecords | null
  extra?: string
  rate?: string
  recordRate?: string
  reason?: string
}

export interface RunForm {
  values: Values
  setValue: (name: string, v: string | boolean) => void
  /** Why a field was left empty although the earlier run had a value, by input id. */
  notes: Record<string, string>
  /** Params of the earlier run that were not copied: the pipeline does not declare them. */
  undeclared: string[]
  /** A pipeline that declares no parameters reads whatever it is given, and only the DLQ can give it
   * (its run route refuses what is not declared): the params as JSON. Null: not asked for. */
  extra: string | null
  setExtra: (v: string) => void
  records: string
  setRecords: (v: string) => void
  /** Records found in Elasticsearch, in place of `records`. The manager holds them: only how many,
   * and the search that finds them again, are here. */
  found: FoundRecords | null
  setFound: (v: FoundRecords | null) => void
  later: boolean
  rate: string
  setRate: (v: string) => void
  recordRate: string
  setRecordRate: (v: string) => void
  reason: string
  setReason: (v: string) => void
  when: string
  setWhen: (v: string) => void
  errors: FieldError[]
  /** A field's error, once the reader has tried to send the form. */
  show: (id: string) => string | undefined
  touched: boolean
  /** Whether it holds anything the reader put in, which closing it would lose. */
  typed: boolean
  /** Marks the form as tried; false (and the first bad field focused) when it cannot be sent. */
  check: () => boolean
  /** What is sent. */
  params: Record<string, unknown>
  options: RunOptions
  parsed: unknown[] | null
  /** Forget what was typed for one pipeline or run, before another is filled in. */
  clear: () => void
}

/** `later`: the form asks for a time too. */
export function useRunForm(p: Pipeline | undefined, from: Prefill | undefined, later: boolean): RunForm {
  const [typed, setTyped] = useState<Typed>({ values: {} })
  const [when, setWhen] = useState(inAnHour)
  const [offered] = useState(when)
  const [touched, setTouched] = useState(false)
  const type = (patch: Partial<Typed>) => setTyped((t) => ({ ...t, ...patch }))

  const values = { ...(p ? initialValues(p, from?.params) : {}), ...typed.values }
  // Read once per change: a push run's records can be megabytes.
  const prior = useMemo(() => initialRecords(from?.params.records), [from?.params.records])
  const records = typed.records ?? prior.text
  const push = p?.kind === 'push'
  // What the earlier run had beyond the declared ones, but not what the DLQ adds itself.
  const declared = new Set([...(p?.parameters ?? []).map((x) => x.name), ...(push ? ['records'] : [])])
  const beyond = p ? Object.entries(from?.params ?? {}).filter(([k]) => !declared.has(k) && !k.startsWith('_dlq_')) : []
  const free = later && p?.parameters.length === 0
  const copied = free ? beyond.filter(([, v]) => !masked(v)) : []
  const extra = free ? (typed.extra ?? (copied.length > 0 ? stringify(Object.fromEntries(copied), 2) : '')) : null
  const extraParams = extra?.trim() ? parseJson(extra) : {}
  const rate = typed.rate ?? asLimit(from?.rate_limit)
  const recordRate = typed.recordRate ?? asLimit(from?.record_rate_limit)
  const reason = typed.reason ?? from?.reason ?? ''

  const errors: FieldError[] = []
  const add = (id: string, label: string, text: string | null) => text && errors.push({ id, label, text })
  // Queued, the run would start after the search is gone.
  const found = push && !later ? (typed.found ?? null) : null
  const read = useMemo(() => (push && !found ? readRecords(records) : { records: null, error: null }), [push, found, records])
  add('records', 'records', read.error)
  for (const x of p?.parameters ?? []) add(`p-${x.name}`, x.name, parameterError(x, values[x.name]))
  add('extra-params', 'parameters', isObject(extraParams) ? null : 'Enter a JSON object, e.g. {"region": "eu"}.')
  if (later) add('when', 'start time', Number.isNaN(Date.parse(when)) ? 'Choose when it should run.' : Date.parse(when) <= Date.now() ? 'This time has passed. Choose a later one.' : null)
  const jobs = readLimit(rate, 'jobs')
  add('rate', 'job rate limit', jobs.error)
  const perMinute = readLimit(recordRate, 'records')
  add('record-rate', 'record rate limit', perMinute.error)
  // Counted as the API counts it: characters, not UTF-16 units, without the blanks around them.
  const length = [...reason.trim()].length
  add('reason', 'reason', length > REASON_MAX ? `Keep it to ${REASON_MAX} characters; this is ${num(length)}.` : null)

  const params: Record<string, unknown> = isObject(extraParams) ? { ...(extraParams as object) } : {}
  const notes: Record<string, string> = {}
  for (const x of p?.parameters ?? []) {
    const v = values[x.name]
    if (masked(from?.params[x.name])) notes[`p-${x.name}`] = 'It holds a credential, which is masked here, so it was not copied. Enter it again.'
    if (String(v).trim() === '') continue
    params[x.name] = coerce(x, v)
  }
  if (push && !found) params.records = read.records ?? []
  if (prior.note) notes.records = prior.note
  if (typed.found && later) notes.records = 'Records from Archaeologist cannot wait in the DLQ: start the run now, or paste them here.'

  const filledIn = p ? initialValues(p, from?.params) : {}
  return {
    values,
    setValue: (name, v) => setTyped((t) => ({ ...t, values: { ...t.values, [name]: v } })),
    notes,
    undeclared: beyond.filter((x) => !copied.includes(x)).map(([k]) => k),
    extra,
    setExtra: (v) => type({ extra: v }),
    records,
    setRecords: (v) => type({ records: v }),
    found,
    setFound: (v) => type({ found: v }),
    later,
    rate,
    setRate: (v) => type({ rate: v }),
    recordRate,
    setRecordRate: (v) => type({ recordRate: v }),
    reason,
    setReason: (v) => type({ reason: v }),
    when,
    setWhen,
    errors,
    show: (id) => (touched ? errors.find((e) => e.id === id)?.text : undefined),
    touched,
    typed:
      Object.entries(typed.values).some(([k, v]) => v !== filledIn[k]) ||
      Object.entries(typed).some(([k, v]) => k !== 'values' && Boolean(v)) ||
      when !== offered,
    check: () => {
      setTouched(true)
      if (errors.length > 0) document.getElementById(errors[0].id)?.focus()
      return errors.length === 0
    },
    params,
    options: { rate_limit: jobs.value, record_rate_limit: perMinute.value, reason: reason.trim() || null },
    parsed: read.records,
    clear: () => {
      setTyped((t) => ({ values: {}, reason: t.reason }))
      setTouched(false)
    },
  }
}

const asLimit = (n: number | null | undefined) => (n === null || n === undefined ? '' : String(n))
