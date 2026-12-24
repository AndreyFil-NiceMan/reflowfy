// The fields of a run, shared by the run page and the DLQ's side panel (lib/runForm.ts holds what
// is in them).
import { useEffect, useState } from 'react'
import { Pickaxe } from 'lucide-react'
import type { SearchableSource } from '../api/schema'
import { searchableSources, useStore } from '../api/store'
import type { Pipeline, PipelineParameter } from '../api/types'
import { num } from '../lib/format'
import { asText, describeRecords, masked, REASON_MAX, unsetBool, type RunForm } from '../lib/runForm'
import { Archaeologist } from './Archaeologist'
import './queue-run.css'

const EXAMPLE_RECORDS = JSON.stringify(
  Array.from({ length: 3 }, (_, i) => ({ order_id: `ORD-2026-${48211 + i}`, customer_id: 90311 + i, total: 129.9 + i * 10 })),
  null,
  2,
)

/** An example's name reads as a link in the hint. */
const LINK = { color: 'var(--main-text)', textDecoration: 'underline' }
const EXAMPLE_STRINGS = JSON.stringify(['ORD-2026-48211', 'ORD-2026-48212', 'ORD-2026-48213'], null, 2)

/** The way to records nobody has to paste, and what it loaded. Not for a queued run: a search is
 * kept for half an hour. Nothing is shown until the deployment says it has this. */
function FromElasticsearch({ p, form }: { p: Pipeline; form: RunForm }) {
  const [sources, setSources] = useState<SearchableSource[] | null>(null)
  const [open, setOpen] = useState(false)
  const from = useStore((s) => s.source)
  useEffect(() => {
    if (from === 'probing') return
    let gone = false
    void searchableSources().then((s) => !gone && setSources(s))
    return () => {
      gone = true
    }
  }, [from])
  if (!sources) return null
  const found = form.found
  return (
    <>
      <div className="arch-open" role="group" aria-label="Records from Elasticsearch">
        {found ? (
          <>
            <div>
              <strong>
                {num(found.records)} {found.records === 1 ? 'record' : 'records'} loaded from Elasticsearch
              </strong>
              <p>
                <span className="mono">{found.id_field}</span> of {found.source}, {found.index}. Start the run within {found.minutes} minutes.
              </p>
            </div>
            <div className="arch-open-tools">
              <button type="button" className="btn" onClick={() => setOpen(true)}>
                Change
              </button>
              <button type="button" className="btn" onClick={() => form.setFound(null)}>
                Remove
              </button>
            </div>
          </>
        ) : (
          <>
            <div>
              <strong>Records in Elasticsearch?</strong>
              <p>Archaeologist finds them with a query, so you do not paste them.</p>
            </div>
            <div className="arch-open-tools">
              <button type="button" className="btn" onClick={() => setOpen(true)}>
                <Pickaxe size={15} /> Open Archaeologist
              </button>
            </div>
          </>
        )}
      </div>
      <Archaeologist p={p} sources={sources} open={open} onClose={() => setOpen(false)} loaded={found} onLoad={form.setFound} />
    </>
  )
}

/** The pushed records and a field for each declared parameter. */
export function ParamFields({ p, form }: { p: Pipeline; form: RunForm }) {
  const error = form.show('records')
  return (
    <>
      {p.kind === 'push' && !form.later && <FromElasticsearch p={p} form={form} />}
      {p.parameters.length === 0 && p.kind !== 'push' && form.extra === null && <p className="dim">This pipeline takes no parameters.</p>}
      {p.kind === 'push' && !form.found && (
        <div className="field">
          <label htmlFor="records">
            records <span className="req">required · JSON list of objects or strings</span>
          </label>
          <textarea
            id="records"
            className="textarea"
            spellCheck={false}
            value={form.records}
            aria-invalid={Boolean(error)}
            aria-describedby={error ? 'records-hint records-err' : 'records-hint'}
            placeholder={'[\n  {"order_id": "ORD-2026-48211", "customer_id": 90311}\n]\n\nor\n\n["ORD-2026-48211", "ORD-2026-48212"]'}
            onChange={(e) => form.setRecords(e.target.value)}
          />
          <span id="records-hint" className="hint">
            {form.notes.records && <strong>{form.notes.records} </strong>}
            {form.parsed && (
              <>
                <strong>Pushes {describeRecords(form.parsed)}.</strong>{' '}
              </>
            )}
            Split into jobs of {p.records_per_job} records. Each job gets its share as <span className="mono">pushed_records</span>. Insert an example:{' '}
            <button type="button" className="copy" style={LINK} aria-label="Insert example objects" onClick={() => form.setRecords(EXAMPLE_RECORDS)}>
              objects
            </button>{' '}
            or{' '}
            <button type="button" className="copy" style={LINK} aria-label="Insert example strings" onClick={() => form.setRecords(EXAMPLE_STRINGS)}>
              strings
            </button>
          </span>
          {error && (
            <span id="records-err" className="err">
              {error}
            </span>
          )}
        </div>
      )}
      {p.parameters.length > 0 && (
        <div className="form-row">
          {p.parameters.map((x) => (
            <ParamField
              key={x.name}
              x={x}
              value={form.values[x.name]}
              note={form.notes[`p-${x.name}`]}
              error={form.show(`p-${x.name}`)}
              onChange={(v) => form.setValue(x.name, v)}
            />
          ))}
        </div>
      )}
      {form.extra !== null && (
        <div className="field">
          <label htmlFor="extra-params">
            {p.kind === 'push' ? 'Other parameters' : 'Parameters'} <span className="req">optional · JSON object</span>
          </label>
          <textarea
            id="extra-params"
            className="textarea reason-input"
            spellCheck={false}
            value={form.extra}
            aria-invalid={Boolean(form.show('extra-params'))}
            aria-describedby="extra-params-hint"
            placeholder={'{"region": "eu"}'}
            onChange={(e) => form.setExtra(e.target.value)}
          />
          <span id="extra-params-hint" className={form.show('extra-params') ? 'err' : 'hint'}>
            {form.show('extra-params') ?? `${p.name} declares no parameters, so nothing checks these.`}
          </span>
        </div>
      )}
      {form.undeclared.length > 0 && (
        <p className="dim" style={{ fontSize: 12 }}>
          Not copied, because {form.extra === null ? `${p.name} does not declare` : 'the console is not shown'} {form.undeclared.length === 1 ? 'it' : 'them'}: <span className="mono">{form.undeclared.join(', ')}</span>.
        </p>
      )}
    </>
  )
}

function ParamField({
  x,
  value,
  note,
  error,
  onChange,
}: {
  x: PipelineParameter
  value: string | boolean
  note?: string
  error?: string
  onChange: (v: string | boolean) => void
}) {
  const id = `p-${x.name}`
  if (x.type === 'bool' && !unsetBool(x)) {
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
      <label htmlFor={id}>
        <span className="mono">{x.name}</span>
        <span className="req">{x.required ? 'required' : 'optional'}</span>
      </label>
      {x.type === 'bool' ? (
        <select className="select" {...common} value={String(value)} onChange={(e) => onChange(e.target.value)}>
          <option value="">Not set</option>
          <option value="true">true</option>
          <option value="false">false</option>
        </select>
      ) : x.choices ? (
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
          placeholder={x.default !== undefined && !masked(x.default) ? `Default: ${asText(x.default)}` : undefined}
          onChange={(e) => onChange(e.target.value)}
        />
      )}
      <span className={error ? 'err' : 'hint'} id={`${id}-hint`}>
        {error ?? (
          <>
            {note && <strong>{note} </strong>}
            {x.description} {x.type === 'int' || x.type === 'float' ? `(${x.type})` : ''}
            {x.type === 'list' && 'Commas between the items; quote a number to send it as text.'}
          </>
        )}
      </span>
    </div>
  )
}

/** Both limits, each named by what it counts. */
export function LimitFields({ p, form }: { p: Pipeline | undefined; form: RunForm }) {
  const own = (n: number | null | undefined) => (n ? `Pipeline default: ${num(n)}` : 'No limit')
  return (
    <div className="form-row">
      <LimitField
        id="rate"
        label="Job rate limit"
        unit="jobs per minute"
        hint="How fast jobs are sent to the workers."
        placeholder={own(p?.rate_limit)}
        value={form.rate}
        error={form.show('rate')}
        onChange={form.setRate}
      />
      <LimitField
        id="record-rate"
        label="Record rate limit"
        unit="records per minute"
        hint="How fast records reach the destination, all workers together."
        placeholder={own(p?.record_rate_limit)}
        value={form.recordRate}
        error={form.show('record-rate')}
        onChange={form.setRecordRate}
      />
    </div>
  )
}

function LimitField({
  id,
  label,
  unit,
  hint,
  placeholder,
  value,
  error,
  onChange,
}: {
  id: string
  label: string
  unit: string
  hint: string
  placeholder: string
  value: string
  error?: string
  onChange: (v: string) => void
}) {
  return (
    <div className="field">
      <label htmlFor={id}>
        {label} <span className="req">{unit}</span>
      </label>
      <input
        id={id}
        className="input"
        inputMode="decimal"
        placeholder={placeholder}
        value={value}
        aria-invalid={Boolean(error)}
        aria-describedby={`${id}-hint`}
        onChange={(e) => onChange(e.target.value)}
      />
      <span id={`${id}-hint`} className={error ? 'err' : 'hint'}>
        {error ?? `${hint} Empty: the pipeline’s own. 0: no limit.`}
      </span>
    </div>
  )
}

export function WhenField({ form }: { form: RunForm }) {
  const error = form.show('when')
  return (
    <div className="field">
      <label htmlFor="when">Start at</label>
      <input
        id="when"
        type="datetime-local"
        className="input"
        value={form.when}
        aria-invalid={Boolean(error)}
        aria-describedby="when-hint"
        onChange={(e) => form.setWhen(e.target.value)}
      />
      <span id="when-hint" className={error ? 'err' : 'hint'}>
        {error ?? 'Your local time. The run uses the deployment’s mode.'}
      </span>
    </div>
  )
}

export function ReasonField({ form }: { form: RunForm }) {
  const error = form.show('reason')
  return (
    <div className="field">
      <label htmlFor="reason">
        Reason <span className="req">optional</span>
      </label>
      <textarea
        id="reason"
        className="textarea reason-input"
        rows={2}
        placeholder="e.g. Re-run the EU tenant after the CRM fix, INC-2291"
        value={form.reason}
        aria-invalid={Boolean(error)}
        aria-describedby="reason-hint"
        onChange={(e) => form.setReason(e.target.value)}
      />
      <span id="reason-hint" className={error ? 'err' : 'hint'}>
        {error ?? `Why this run is started. Shown on the execution; up to ${REASON_MAX} characters.`}
      </span>
    </div>
  )
}
