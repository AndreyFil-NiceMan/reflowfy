import { useMemo, useState, type FormEvent } from 'react'
import { Link, useNavigate, useParams, useSearchParams } from 'react-router-dom'
import { CalendarClock, CircleAlert, Play } from 'lucide-react'
import { ActionError, runPipeline, scheduleDlq, useStore, useWatchExecution } from '../api/store'
import { url } from '../api/client'
import { runRequest, scheduleBody } from '../api/live'
import type { ExecutionMode, Pipeline, PipelineParameter } from '../api/types'
import { Crumbs } from '../components/Crumbs'
import { Empty, Plate } from '../components/bits'
import { useToast } from '../components/overlays'
import { num } from '../lib/format'

type Values = Record<string, string | boolean>

/** A value as its field shows it: lists and objects as the JSON the field reads back. */
const asText = (v: unknown) => (typeof v === 'object' && v !== null ? JSON.stringify(v) : String(v))
/** What the manager puts in place of a credential: the run's own value is not to be had. */
const MASKED = '***'

/** Whether an earlier run's value can stand in this field (the parameter may have changed since). */
const fits = (x: PipelineParameter, v: unknown) => v !== undefined && v !== null && (typeof v !== 'object' || x.type === 'list' || x.type === 'dict')

function initialValues(p: Pipeline, from: Record<string, unknown> | undefined): Values {
  const v: Values = {}
  for (const x of p.parameters) {
    const prior = from?.[x.name]
    if (prior === MASKED) v[x.name] = ''
    else if (fits(x, prior)) v[x.name] = x.type === 'bool' ? Boolean(prior) : asText(prior)
    else if (x.type === 'bool') v[x.name] = Boolean(x.default)
    else v[x.name] = x.default === undefined ? '' : asText(x.default)
  }
  return v
}

const EXAMPLE_RECORDS = JSON.stringify(
  Array.from({ length: 3 }, (_, i) => ({ order_id: `ORD-2026-${48211 + i}`, customer_id: 90311 + i, total: 129.9 + i * 10 })),
  null,
  2,
)

function validate(p: Pipeline, values: Values, records: string): { errors: Record<string, string>; parsed: unknown[] | null } {
  const errors: Record<string, string> = {}
  for (const x of p.parameters) {
    const v = values[x.name]
    if (x.type === 'bool') continue
    const s = String(v ?? '').trim()
    if (x.required && !s) {
      errors[x.name] = `${x.name} is required.`
      continue
    }
    if (!s) continue
    if (x.type === 'int' && !/^-?\d+$/.test(s)) errors[x.name] = 'Enter a whole number, e.g. 5000.'
    if (x.type === 'float' && Number.isNaN(Number(s))) errors[x.name] = 'Enter a number, e.g. 2.5.'
    if (x.type === 'dict' && !isObject(parseJson(s))) errors[x.name] = 'Enter a JSON object, e.g. {"region": "eu"}.'
    if (x.choices && !x.choices.includes(s)) errors[x.name] = `Pick one of ${x.choices.join(', ')}.`
  }
  let parsed: unknown[] | null = null
  if (p.kind === 'push') {
    if (!records.trim()) errors.records = 'Paste the records to push: a JSON list of objects.'
    else {
      try {
        const j: unknown = JSON.parse(records)
        if (!Array.isArray(j)) errors.records = 'records must be a JSON list, e.g. [{"order_id": "…"}].'
        else if (j.length === 0) errors.records = 'records is empty: the API rejects an empty list.'
        else {
          const bad = j.findIndex((r) => typeof r !== 'object' || r === null || Array.isArray(r))
          if (bad >= 0) errors.records = `Record ${bad + 1} is not a JSON object.`
          else parsed = j
        }
      } catch (e) {
        errors.records = `Not valid JSON: ${(e as Error).message}`
      }
    }
  }
  return { errors, parsed }
}

function parseJson(s: string): unknown {
  try {
    return JSON.parse(s)
  } catch {
    return undefined
  }
}

const isObject = (v: unknown) => typeof v === 'object' && v !== null && !Array.isArray(v)

function coerce(x: PipelineParameter, v: string | boolean): unknown {
  if (x.type === 'bool') return Boolean(v)
  if (x.type === 'int') return Number.parseInt(String(v), 10)
  if (x.type === 'float') return Number(v)
  // A list is a JSON list, or comma-separated words; an object is JSON (checked by validate).
  if (x.type === 'list') {
    const j = parseJson(String(v))
    return Array.isArray(j) ? j : String(v).split(',').map((w) => w.trim()).filter(Boolean)
  }
  if (x.type === 'dict') return parseJson(String(v))
  return v
}

/** What `Queue run` sends. */
function dlqRequest(pipeline: string, params: Record<string, unknown>, when: string) {
  const at = Date.parse(when)
  return { route: '/dlq/schedule', query: undefined, body: scheduleBody(pipeline, params, Number.isNaN(at) ? new Date() : new Date(at)) }
}

const INLINE_BODY = 2000
/** The request as a shell line that can be pasted. A long body goes in a file of its own. */
function curlOf(r: { route: string; query?: Record<string, string | number | null>; body?: unknown }, token: boolean): { command: string; file: number | null } {
  const quote = (s: string) => `'${s.replace(/'/g, `'\\''`)}'`
  const lines = [`curl -X POST "$REFLOWFY_URL"${quote(url(r.route, r.query))}`]
  if (token) lines.push('-H "Authorization: Bearer $REFLOWFY_API_TOKEN"')
  let file: number | null = null
  if (r.body !== undefined) {
    const text = JSON.stringify(r.body, null, 2)
    lines.push('-H "Content-Type: application/json"')
    if (text.length > INLINE_BODY) file = text.length
    lines.push(`-d ${file ? '@body.json' : quote(text)}`)
  }
  return { command: lines.join(' \\\n  '), file }
}

export function RunPipeline() {
  const { name = '' } = useParams()
  const [search] = useSearchParams()
  const p = useStore((s) => s.pipelines.find((x) => x.name === name))
  const from = useStore((s) => s.executions.find((e) => e.execution_id === search.get('from')))
  // Live, a listed run has no params until its /stats is read.
  useWatchExecution(search.get('from') ?? '')
  const navigate = useNavigate()
  const toast = useToast()

  const [values, setValues] = useState<Values>(() => (p ? initialValues(p, from?.runtime_params) : {}))
  // Seed again once the pipeline (or the ?from= run) loads: live, the first render has neither.
  const seedKey = p ? `${p.name}:${from?.execution_id ?? ''}:${JSON.stringify(from?.runtime_params ?? {})}` : null
  const [seededFor, setSeededFor] = useState(seedKey)
  if (p && seedKey !== seededFor) {
    setSeededFor(seedKey)
    setValues(initialValues(p, from?.runtime_params))
  }
  const [records, setRecords] = useState('')
  const [mode, setMode] = useState<ExecutionMode | null>(null)
  const [rate, setRate] = useState('')
  const [later, setLater] = useState(false)
  const [when, setWhen] = useState(() => {
    const d = new Date(Date.now() + 3600_000)
    d.setSeconds(0, 0)
    return new Date(d.getTime() - d.getTimezoneOffset() * 60_000).toISOString().slice(0, 16)
  })
  const [reason, setReason] = useState('')
  // The API keeps no note on a DLQ run yet (BACKEND_GAPS: the DLQ `reason`), so live asks for none.
  const notes = useStore((st) => st.source) !== 'live'
  const deployed = useStore((st) => st.health?.mode)
  const token = useStore((st) => st.config?.auth !== false)
  const [touched, setTouched] = useState(false)
  const [busy, setBusy] = useState(false)

  const { errors, parsed } = useMemo(() => (p ? validate(p, values, records) : { errors: {}, parsed: null }), [p, values, records])

  if (!p) {
    return (
      <>
        <Crumbs title="Pipeline not found" items={[{ label: 'Pipelines', to: '/pipelines' }, { label: name }]} />
        <Empty title={`No pipeline named ${name}`} action={<Link className="btn" to="/pipelines">All pipelines</Link>} />
      </>
    )
  }

  const rateErr = rate.trim() && (Number.isNaN(Number(rate)) || Number(rate) <= 0) ? 'A rate limit is a positive number of jobs per minute.' : ''
  const whenErr = !later ? '' : Number.isNaN(Date.parse(when)) ? 'Choose when it should run.' : Date.parse(when) <= Date.now() ? 'This time has passed. Choose a later one.' : ''
  const allErrors: Record<string, string> = { ...errors, ...(rateErr && !later ? { rate_limit: rateErr } : {}), ...(whenErr ? { when: whenErr } : {}) }
  const hasErrors = Object.keys(allErrors).length > 0
  const body: Record<string, unknown> = {}
  for (const x of p.parameters) {
    const v = values[x.name]
    if (x.type !== 'bool' && String(v).trim() === '') continue
    body[x.name] = coerce(x, v)
  }
  if (p.kind === 'push') body.records = parsed ?? []
  const jobsEstimate = p.kind === 'push' && parsed ? Math.ceil(parsed.length / (p.records_per_job ?? 100)) : null

  const curl = curlOf(
    later ? dlqRequest(p.name, body, when) : { route: p.run_path, ...runRequest(p, body, mode, rate && !rateErr ? Number(rate) : null) },
    token,
  )

  const submit = (ev: FormEvent) => {
    ev.preventDefault()
    setTouched(true)
    if (hasErrors) {
      // aria-invalid is only rendered once touched, so find the first bad field by its id.
      const k = Object.keys(allErrors)[0]
      document.getElementById(k === 'records' || k === 'when' ? k : k === 'rate_limit' ? 'rate' : `p-${k}`)?.focus()
      return
    }
    setBusy(true)
    void (async () => {
      try {
        if (later) {
          await scheduleDlq(p.name, body, new Date(when).toISOString(), reason || 'Scheduled from the console')
          toast('ok', <>Queued in the DLQ for {new Date(when).toLocaleString('en-GB')}. <Link to="/dlq">Open DLQ</Link></>)
          navigate('/dlq')
        } else {
          const id = await runPipeline(p.name, body, { mode, rate_limit: rate ? Number(rate) : null })
          toast('ok', `${p.name} accepted (202). Planning has started.`)
          navigate(`/executions/${id}`)
        }
      } catch (e) {
        toast('fail', e instanceof ActionError ? e.message : 'The API did not answer; nothing was started.')
        setBusy(false)
      }
    })()
  }

  const show = (k: string) => (touched ? allErrors[k] : undefined)

  return (
    <>
      <Crumbs title={`Run ${p.name}`} items={[{ label: 'Pipelines', to: '/pipelines' }, { label: p.name, to: `/pipelines/${p.name}` }, { label: 'Run' }]} />
      <div className="page-head">
        <div>
          <h1>Run {p.name}</h1>
          <p>
            {p.description} {from && <>Prefilled from execution <span className="mono">{from.execution_id.slice(0, 8)}</span>.</>}
          </p>
        </div>
      </div>

      <form className="run-layout" onSubmit={submit} noValidate>
        <div className="panel">
          <div className="form-section">
            <Plate p={p} />
          </div>
          <div className="form-section" data-guide="parameters">
            <h2>Parameters</h2>
            {p.parameters.length === 0 && p.kind !== 'push' && <p className="dim">This pipeline takes no parameters.</p>}
            {p.kind === 'push' && (
              <div className="field">
                <label htmlFor="records">
                  records <span className="req">required · JSON list of objects</span>
                </label>
                <textarea
                  id="records"
                  className="textarea"
                  spellCheck={false}
                  value={records}
                  aria-invalid={Boolean(show('records'))}
                  aria-describedby="records-hint records-err"
                  placeholder={'[\n  {"order_id": "ORD-2026-48211", "customer_id": 90311}\n]'}
                  onChange={(e) => setRecords(e.target.value)}
                />
                <span id="records-hint" className="hint">
                  Split into jobs of {p.records_per_job} records. Each job gets its share as <span className="mono">pushed_records</span>.{' '}
                  <button type="button" className="copy" style={{ color: 'var(--run)', textDecoration: 'underline' }} onClick={() => setRecords(EXAMPLE_RECORDS)}>
                    Insert an example
                  </button>
                </span>
                {show('records') && (
                  <span id="records-err" className="err">
                    {show('records')}
                  </span>
                )}
              </div>
            )}
            <div className="form-row">
              {p.parameters.map((x) => (
                <ParamField key={x.name} x={x} value={values[x.name]} error={show(x.name)} onChange={(v) => setValues((s) => ({ ...s, [x.name]: v }))} />
              ))}
            </div>
          </div>

          <div className="form-section" data-guide="run-options">
            <h2>Execution</h2>
            <label className="check">
              <input type="checkbox" checked={later} onChange={(e) => setLater(e.target.checked)} />
              Run later instead: queue it in the DLQ
            </label>
            {!later && <div className="form-row">
              <div className="field">
                <span className="label" id="mode-label">Mode</span>
                <div className="segmented" role="group" aria-labelledby="mode-label">
                  <button type="button" aria-pressed={mode === null} onClick={() => setMode(null)}>
                    Default
                  </button>
                  <button type="button" aria-pressed={mode === 'distributed'} onClick={() => setMode('distributed')}>
                    Distributed
                  </button>
                  <button type="button" aria-pressed={mode === 'local'} onClick={() => setMode('local')}>
                    Local
                  </button>
                </div>
                <span className="hint">{mode === null ? `What this deployment is set to${deployed ? `: ${deployed}` : ' (EXECUTION_MODE)'}.` : mode === 'distributed' ? 'Jobs go to Kafka and the worker pool.' : 'Jobs run in the manager’s process. For small runs and debugging.'}</span>
              </div>
              <div className="field">
                <label htmlFor="rate">
                  Rate limit <span className="req">jobs per minute</span>
                </label>
                <input
                  id="rate"
                  className="input"
                  inputMode="decimal"
                  placeholder={p.rate_limit ? `Pipeline default: ${p.rate_limit}` : 'Unlimited'}
                  value={rate}
                  aria-invalid={Boolean(show('rate_limit'))}
                  onChange={(e) => setRate(e.target.value)}
                />
                {show('rate_limit') ? <span className="err">{show('rate_limit')}</span> : <span className="hint">Leave empty to use the pipeline’s own limit.</span>}
              </div>
            </div>}
            {later && (
              <div className="form-row">
                <div className="field">
                  <label htmlFor="when">Start at</label>
                  <input
                    id="when"
                    type="datetime-local"
                    className="input"
                    value={when}
                    aria-invalid={Boolean(show('when'))}
                    onChange={(e) => setWhen(e.target.value)}
                  />
                  {show('when') ? (
                    <span className="err">{show('when')}</span>
                  ) : (
                    <span className="hint">Your local time. A queued run uses the pipeline’s own rate limit and the deployment’s mode.</span>
                  )}
                </div>
                {notes && (
                  <div className="field">
                    <label htmlFor="why">
                      Note <span className="req">optional</span>
                    </label>
                    <input id="why" className="input" placeholder="Why it runs later" value={reason} onChange={(e) => setReason(e.target.value)} />
                  </div>
                )}
              </div>
            )}
          </div>
        </div>

        <aside className="panel summary" aria-labelledby="h-summary" data-guide="request">
          <div className="panel-head">
            <h2 id="h-summary">Request</h2>
          </div>
          <div className="panel-body" style={{ display: 'grid', gap: 16 }}>
            <dl className="kv">
              <dt>Route</dt>
              <dd className="mono" style={{ fontSize: 12 }}>
                {later ? 'POST /dlq/schedule' : `POST ${p.run_path}`}
              </dd>
              <dt>Mode</dt>
              <dd>{(later ? null : mode) ?? `deployment default${deployed ? ` (${deployed})` : ''}`}</dd>
              <dt>Rate limit</dt>
              <dd className="num">{rate && !later ? `${rate}/min (override)` : p.rate_limit ? `${p.rate_limit}/min (pipeline)` : 'Unlimited'}</dd>
              {jobsEstimate !== null && (
                <>
                  <dt>Jobs</dt>
                  <dd className="num">
                    {num(jobsEstimate)} ({num(parsed!.length)} records ÷ {p.records_per_job})
                  </dd>
                </>
              )}
              {p.enable_duplicate_records === false && (
                <>
                  <dt>Dedup</dt>
                  <dd>Records already sent by {p.dedup_key} are dropped</dd>
                </>
              )}
            </dl>
            <pre className="code code-wrap" aria-label="The same request with curl">
              {curl.command}
            </pre>
            {curl.file && (
              <p className="dim" style={{ fontSize: 12 }}>
                <span className="mono">body.json</span> is the {num(curl.file)}-character body: <span className="mono">{'{"records": […], …}'}</span>
              </p>
            )}
            {touched && hasErrors && (
              <div className="callout callout-fail" role="alert">
                <CircleAlert size={16} />
                <div>
                  Fix {Object.keys(allErrors).length === 1 ? 'this field' : `these ${Object.keys(allErrors).length} fields`} first:{' '}
                  {Object.keys(allErrors).join(', ')}.
                </div>
              </div>
            )}
            <button type="submit" className="btn btn-primary" style={{ height: 40 }} disabled={busy}>
              {later ? <CalendarClock size={15} /> : <Play size={15} />}
              {busy ? 'Sending…' : later ? 'Queue run' : `Start ${p.name}`}
            </button>
          </div>
        </aside>
      </form>
    </>
  )
}

function ParamField({ x, value, error, onChange }: { x: PipelineParameter; value: string | boolean; error?: string; onChange: (v: string | boolean) => void }) {
  const id = `p-${x.name}`
  const label = (
    <label htmlFor={id}>
      <span className="mono">{x.name}</span>
      <span className="req">{x.required ? 'required' : 'optional'}</span>
    </label>
  )
  if (x.type === 'bool') {
    return (
      <div className="field">
        <span className="label mono">{x.name}</span>
        <label className="check" htmlFor={id}>
          <input id={id} type="checkbox" checked={Boolean(value)} onChange={(e) => onChange(e.target.checked)} />
          {x.description}
        </label>
      </div>
    )
  }
  const common = {
    id,
    'aria-invalid': Boolean(error),
    'aria-describedby': `${id}-hint`,
  }
  return (
    <div className="field">
      {label}
      {x.choices ? (
        <select className="select" {...common} value={String(value)} onChange={(e) => onChange(e.target.value)}>
          {!x.required && x.default === undefined && <option value="">Not set</option>}
          {x.required && !value && <option value="">Choose…</option>}
          {x.choices.map((c) => (
            <option key={c} value={c}>
              {c}
            </option>
          ))}
        </select>
      ) : (
        <input
          className="input"
          {...common}
          type={x.type === 'date' ? 'date' : 'text'}
          inputMode={x.type === 'int' ? 'numeric' : x.type === 'float' ? 'decimal' : undefined}
          value={String(value)}
          placeholder={x.default !== undefined ? `Default: ${asText(x.default)}` : undefined}
          onChange={(e) => onChange(e.target.value)}
        />
      )}
      {error ? (
        <span className="err" id={`${id}-hint`}>
          {error}
        </span>
      ) : (
        <span className="hint" id={`${id}-hint`}>
          {x.description} {x.type === 'int' || x.type === 'float' ? `(${x.type})` : ''}
        </span>
      )}
    </div>
  )
}
