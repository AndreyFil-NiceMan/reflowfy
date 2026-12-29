// What a run is started with, as a form holds it: the parameters a pipeline declares, the records
// of a push pipeline, both limits, the reason and the time. The run panel and the DLQ's side panel
// share it. Fields and their errors go by the id of their input (`p-<name>` for a parameter), so a
// parameter called `reason` is not the run's reason.
import { useMemo, useState } from 'react'
import type { FoundRecords } from '../api/schema'
import type { Pipeline, PipelineParameter, RunOptions } from '../api/types'
import { dayOf, fieldText, isSent, momentOf, sentText } from './day'
import { parseTyped, plain, stringify, TypedNumber } from './exactJson'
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
const asBool = (v: unknown) => (typeof v === 'string' ? !['false', 'f', 'no', 'n', 'off', '0', ''].includes(v.trim().toLowerCase()) : Boolean(plain(v)))

/** Whether an earlier run's value can stand in this field (the parameter may have changed since). */
const fits = (x: PipelineParameter, v: unknown) => v !== undefined && v !== null && (typeof v !== 'object' || v instanceof TypedNumber || x.type === 'list' || x.type === 'dict')

/** A parameter that is true or false. A bool with other choices is a list like any other. */
export const isFlag = (x: PipelineParameter) => x.type === 'bool' && (!x.choices || (x.choices.length === 2 && x.choices.every((c) => typeof c === 'boolean')))

/** An optional bool without a default is None until it is given, which is not false: its field has
 * a third answer, the empty one. */
export const unsetBool = (x: PipelineParameter) => isFlag(x) && !x.required && x.default === undefined

/** What a list of choices holds for one: its JSON, so that 1 and "1" stay apart. */
export const choiceKey = (c: unknown) => stringify(c)

/** A value as its field shows it: a moment on the reader's clock, 10.0 as the 10 it is to an int,
 * the rest as `asText`. */
export const shownText = (x: PipelineParameter, v: unknown) =>
  x.type === 'datetime' && isSent(String(v)) ? fieldText(new Date(String(v))) : asText(x.type === 'int' ? plain(v) : v)

/** A choice as it reads: as JSON where its text alone is blank or could be another choice. */
export const choiceLabel = (x: PipelineParameter, c: unknown) =>
  String(c).trim() === '' || x.choices!.filter((o) => String(o) === String(c)).length > 1 ? stringify(c) : String(c)

/** The choice a value is, or names in text; one that is not offered (any more) stays its text. */
export function choiceValue(x: PipelineParameter, v: unknown): string {
  const same = x.choices!.find((c) => stringify(c) === stringify(v)) ?? x.choices!.find((c) => String(plain(c)) === String(plain(v)))
  return same === undefined ? asText(v) : choiceKey(same)
}

/** An earlier run's value that a field shows as nothing, though it was given: blank text or null.
 * Undefined when there is none. `nullable`: whether what is started now can be given null. */
function givenEmpty(x: PipelineParameter, v: unknown, nullable: boolean): string | null | undefined {
  if (x.choices?.some((c) => c === v)) return undefined
  if (v === null) return nullable && !x.required ? null : undefined
  return typeof v === 'string' && v.trim() === '' && x.type === 'str' && !x.choices ? v : undefined
}

const boolField = (x: PipelineParameter, v: unknown): string | boolean => (unsetBool(x) ? (v === undefined ? '' : String(asBool(v))) : asBool(v))

function initialValues(p: Pipeline, from: Record<string, unknown> | undefined): Values {
  const v: Values = {}
  for (const x of p.parameters) {
    const prior = from?.[x.name]
    const text = (value: unknown) => (x.choices ? choiceValue(x, value) : shownText(x, value))
    if (masked(prior)) v[x.name] = isFlag(x) ? boolField(x, x.default) : ''
    else if (fits(x, prior)) v[x.name] = isFlag(x) ? boolField(x, prior) : text(prior)
    else if (isFlag(x)) v[x.name] = boolField(x, x.default)
    else v[x.name] = x.default === undefined || masked(x.default) ? '' : text(x.default)
  }
  return v
}

/** How many records a run pushed, by the records themselves or by the number kept of them. */
export function recordCount(records: unknown): number | undefined {
  if (Array.isArray(records)) return records.length
  const count = isObject(records) ? (records as { count?: unknown }).count : undefined
  return typeof count === 'number' ? count : undefined
}

/** The records of an earlier run, or why there are none to copy. A run keeps only their count; a
 * queued one keeps them. */
function initialRecords(records: unknown): { text: string; note: string | null } {
  if (Array.isArray(records)) {
    if (masked(records)) return { text: '', note: 'These records held credentials, which are masked here. Paste them again.' }
    return { text: stringify(records, 2), note: null }
  }
  const count = recordCount(records)
  if (count === undefined) return { text: '', note: null }
  return { text: '', note: `That run pushed ${plural(count, 'record')}. Only their number is kept, so paste the records again.` }
}

function parseJson(s: string): unknown {
  try {
    return parseTyped(s)
  } catch {
    return undefined
  }
}

const isObject = (v: unknown) => typeof v === 'object' && v !== null && !Array.isArray(v) && !(v instanceof TypedNumber)

function parameterError(x: PipelineParameter, v: string | boolean | undefined): string | null {
  if (isFlag(x)) return null
  const s = String(v ?? '').trim()
  if (!s) return x.required ? `${x.name} is required.` : null
  if (x.choices) return x.choices.some((c) => choiceKey(c) === s) ? null : `Pick one of ${x.choices.map((c) => choiceLabel(x, c)).join(', ')}.`
  if (x.type === 'int' && !/^-?\d+$/.test(s)) return 'Enter a whole number, e.g. 5000.'
  if (x.type === 'float' && !Number.isFinite(Number(s))) return 'Enter a number, e.g. 2.5.'
  if (x.type === 'date' && !dayOf(s)) return 'Enter a day that exists as YYYY-MM-DD, e.g. 2026-12-27.'
  if (x.type === 'datetime' && !momentOf(s)) return 'Enter a date and time that exist, e.g. 2026-12-27 17:30:00.'
  if (x.type === 'dict' && !isObject(parseJson(s))) return 'Enter a JSON object, e.g. {"region": "eu"}.'
  if (x.type === 'list' && !readList(s)) return 'Not a valid JSON list, e.g. ["a", "b"].'
  return null
}

/** One item between commas; undefined when it begins as JSON and is not. */
function readItem(item: string): unknown {
  const v = parseJson(item)
  if (/^["[{]/.test(item)) return v
  return v === undefined || v === null || typeof v === 'boolean' ? item : v
}

/** What a list field holds: a JSON list, or its items with commas or new lines between them. Numbers are
 * numbers and quoted text is text, as in JSON; anything else is words. Undefined when an item that
 * begins as JSON is not. */
function readList(s: string): unknown[] | undefined {
  const list = parseJson(s)
  if (Array.isArray(list)) return list
  const json = parseJson(`[${s.replace(/,\s*$/, '')}]`)
  if (Array.isArray(json) && json.every((x) => x !== null && typeof x !== 'boolean')) return json
  // A comma inside quotes is part of its item.
  const items = (s.match(/\s*"(?:[^"\\]|\\.)*"[^,\n]*|[^,\n]+/g) ?? []).map((w) => w.trim()).filter(Boolean).map(readItem)
  return items.includes(undefined) ? undefined : items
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
    j = parseTyped(text)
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
    const kind = r === null ? 'null' : Array.isArray(r) ? 'list' : typeof r === 'bigint' || r instanceof TypedNumber ? 'number' : typeof r
    counts.set(kind, (counts.get(kind) ?? 0) + 1)
  }
  const parts = [...counts].map(([k, n]) => `${num(n)} ${k}${n === 1 ? '' : 's'}`)
  return parts.join(', ').replace(/, ([^,]*)$/, ' and $1')
}

function coerce(x: PipelineParameter, v: string | boolean): unknown {
  if (x.choices && !isFlag(x)) return x.choices.find((c) => choiceKey(c) === v)
  if (x.type === 'bool') return asBool(v)
  if (x.type === 'int') {
    const n = Number(v)
    return Number.isSafeInteger(n) ? n : /^\s*-?\d+\s*$/.test(String(v)) ? BigInt(String(v)) : n
  }
  // As it was typed; .5 and 007 are no JSON.
  if (x.type === 'float') return parseJson(String(v)) ?? Number(v)
  if (x.type === 'list') return readList(String(v).trim())
  if (x.type === 'dict') return parseJson(String(v))
  if (x.type === 'date') return String(v).trim()
  if (x.type === 'datetime') return momentOf(String(v).trim()) && sentText(String(v).trim())
  return v
}

/** Between these a limit reads as it was typed (`num` keeps three decimals). */
const LIMIT_MIN = 0.001
const LIMIT_MAX = 1_000_000_000

/** A limit as typed: null when empty (the pipeline's own), or why it is not one. */
export function readLimit(text: string, unit: 'jobs' | 'records'): { value: number | null; error: string | null } {
  const s = text.trim()
  if (!s) return { value: null, error: null }
  const n = Number(s)
  // Number() alone also reads 0x10 and 1e300.
  if (!/^(\d+\.?\d*|\.\d+)$/.test(s)) return { value: null, error: `Enter a number of ${unit} per minute, 0 for no limit, or leave it empty.` }
  if (n !== 0 && (n < LIMIT_MIN || n > LIMIT_MAX)) return { value: null, error: `Enter ${LIMIT_MIN} to ${num(LIMIT_MAX)} ${unit} per minute, 0 for no limit, or leave it empty.` }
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
  /** What the earlier run gave where a field shows nothing, by parameter name. It is sent again
   * until the field is changed. */
  empties: Record<string, string>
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
  /** Forget what was typed for one pipeline, before another's parameters are filled in. */
  clearParams: () => void
  /** The same before another run is filled in, which brings its limits too. */
  clear: () => void
}

/** `later`: the form asks for a time too. */
export function useRunForm(p: Pipeline | undefined, from: Prefill | undefined, later: boolean): RunForm {
  const [typed, setTyped] = useState<Typed>({ values: {} })
  const [when, setWhen] = useState(inAnHour)
  const [offered] = useState(when)
  const [touched, setTouched] = useState(false)
  const type = (patch: Partial<Typed>) => setTyped((t) => ({ ...t, ...patch }))

  const push = p?.kind === 'push'
  // Queued, the run would start after the search is gone.
  const found = push && !later ? (typed.found ?? null) : null
  // Null goes in JSON only, and a pipeline's own run route takes its parameters in the query.
  const nullable = later || found !== null
  const kept = new Map<string, string | null>()
  for (const x of p?.parameters ?? []) {
    const v = x.name in typed.values ? undefined : givenEmpty(x, from?.params[x.name], nullable)
    if (v !== undefined) kept.set(x.name, v)
  }
  const values = { ...(p ? initialValues(p, from?.params) : {}), ...Object.fromEntries([...kept].map(([k, v]) => [k, v ?? ''])), ...typed.values }
  // Read once per change: a push run's records can be megabytes.
  const prior = useMemo(() => initialRecords(from?.params.records), [from?.params.records])
  const records = typed.records ?? prior.text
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
  const read = useMemo(() => (push && !found ? readRecords(records) : { records: null, error: null }), [push, found, records])
  add('records', 'records', read.error)
  for (const x of p?.parameters ?? []) add(`p-${x.name}`, x.name, kept.has(x.name) ? null : parameterError(x, values[x.name]))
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
  const empties: Record<string, string> = {}
  for (const x of p?.parameters ?? []) {
    const v = values[x.name]
    if (masked(from?.params[x.name])) notes[`p-${x.name}`] = 'It holds a credential, which is masked here, so it was not copied. Enter it again.'
    if (kept.has(x.name)) {
      const given = kept.get(x.name)!
      params[x.name] = given
      empties[x.name] = given === null ? 'null' : given === '' ? 'Empty text' : 'Blank text'
      continue
    }
    if (from?.params[x.name] === null && !nullable && x.default !== undefined && !(x.name in typed.values))
      notes[`p-${x.name}`] = 'That run was given null. Only a queued run can be, so this is the default.'
    if (String(v).trim() === '') continue
    // A moment that was not touched goes as it was given: a fraction of a second is not shown.
    const given = [from?.params[x.name], x.default].find((g) => typeof g === 'string' && isSent(g) && shownText(x, g) === v)
    params[x.name] = x.type === 'datetime' && given ? given : coerce(x, v)
  }
  if (push && !found) params.records = read.records ?? []
  if (prior.note) notes.records = prior.note
  if (typed.found && later) notes.records = 'Records from Archaeologist cannot wait in the DLQ: start the run now, or paste them here.'

  const filledIn = p ? initialValues(p, from?.params) : {}
  return {
    values,
    setValue: (name, v) => setTyped((t) => ({ ...t, values: { ...t.values, [name]: v } })),
    notes,
    empties,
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
    clearParams: () => {
      setTyped(({ rate, recordRate, reason }) => ({ values: {}, rate, recordRate, reason }))
      setTouched(false)
    },
    clear: () => {
      setTyped((t) => ({ values: {}, reason: t.reason }))
      setTouched(false)
    },
  }
}

const asLimit = (n: number | null | undefined) => (n === null || n === undefined ? '' : String(n))
