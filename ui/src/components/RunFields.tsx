// The fields of a run, shared by the run panel and the DLQ's side panel (lib/runForm.ts holds what
// is in them).
import { useEffect, useState, type ReactNode } from 'react'
import { Pickaxe } from 'lucide-react'
import type { SearchableSource } from '../api/schema'
import { failure, searchableSources, useStore } from '../api/store'
import type { Pipeline, PipelineParameter } from '../api/types'
import { writtenIn } from '../lib/day'
import { num, plural } from '../lib/format'
import { choiceKey, choiceLabel, choiceValue, describeRecords, isFlag, masked, REASON_MAX, shownText, unsetBool, type RunForm } from '../lib/runForm'
import { Archaeologist } from './Archaeologist'
import { Checkbox } from '@/components/ui/checkbox'
import { Label } from '@/components/ui/label'
import { Button } from '@/components/ui/button'
import { Field, FieldDescription, FieldError, FieldLabel, FieldTitle } from '@/components/ui/field'
import { Textarea } from '@/components/ui/textarea'
import { Input } from '@/components/ui/input'
import { DateField } from './DateField'
import { DateTimeField } from './DateTimeField'
import { Hint, Pick } from './controls'

const EXAMPLE_RECORDS = JSON.stringify(
  Array.from({ length: 3 }, (_, i) => ({ order_id: `ORD-2026-${48211 + i}`, customer_id: 90311 + i, total: 129.9 + i * 10 })),
  null,
  2,
)

/** An example's name reads as a link in the hint. */
const LINK = { color: 'var(--main-text)', textDecoration: 'underline' }
const EXAMPLE_STRINGS = JSON.stringify(['ORD-2026-48211', 'ORD-2026-48212', 'ORD-2026-48213'], null, 2)

/** The way to records nobody has to paste, and what it loaded: `box` stands above the records,
 * `panel` is Archaeologist. The whole form holds them, not its first step, so a look at another
 * step loses nothing of a search. Nothing is shown until the deployment says it has this.
 * `gone`: the search a run was refused for. `typed`: whether Archaeologist holds anything written. */
export function useRecordSearch(p: Pipeline, form: RunForm, gone: string | null): { box: ReactNode; panel: ReactNode; typed: boolean } {
  const [asked, setAsked] = useState(1)
  const [answer, setAnswer] = useState<{ to: number; sources: SearchableSource[] | null; unread: string }>({ to: 0, sources: null, unread: '' })
  const [open, setOpen] = useState(false)
  const [typed, setTyped] = useState(false)
  const from = useStore((s) => s.source)
  const push = p.kind === 'push'
  useEffect(() => {
    if (from === 'probing' || !push) return
    let left = false
    const read = (sources: SearchableSource[] | null, unread: string) => !left && setAnswer({ to: asked, sources, unread })
    searchableSources().then((s) => read(s, ''), (e: unknown) => read(null, failure(e)))
    return () => {
      left = true
    }
  }, [from, push, asked])
  const { sources, unread } = answer
  if (!sources && !unread) return { box: null, panel: null, typed }
  const found = form.found
  return {
    box: (
      <div className="arch-open" role="group" aria-label="Records from Elasticsearch">
        {found ? (
          <>
            <div>
              <strong>
                {num(found.records)} {found.records === 1 ? 'record' : 'records'} loaded from Elasticsearch
              </strong>
              <p>
                <span className="mono">{found.id_field}</span> of {found.source}, {found.index}. {found.pit_id === gone ? 'This search is gone: find the records again.' : `Start the run within ${found.minutes} minutes.`}
              </p>
            </div>
            <div className="arch-open-tools">
              <Button type="button" variant="outline" onClick={() => setOpen(true)}>
                Change
              </Button>
              <Button type="button" variant="outline" onClick={() => form.setFound(null)}>
                Remove
              </Button>
            </div>
          </>
        ) : (
          <>
            <div>
              <strong>Records in Elasticsearch?</strong>
              <p>{unread ? `The sources to search could not be read. ${unread}` : 'Archaeologist finds them with a query, so you do not paste them.'}</p>
            </div>
            <div className="arch-open-tools">
              {unread ? (
                <Button type="button" variant="outline" onClick={() => setAsked((n) => n + 1)}>
                  {answer.to !== asked ? 'Reading…' : 'Try again'}
                </Button>
              ) : (
                <Button type="button" variant="outline" onClick={() => setOpen(true)}>
                  <Pickaxe /> Open Archaeologist
                </Button>
              )}
            </div>
          </>
        )}
      </div>
    ),
    panel: sources && <Archaeologist p={p} sources={sources} open={open} onClose={() => setOpen(false)} loaded={found} gone={gone} onLoad={form.setFound} onTyped={setTyped} />,
    typed,
  }
}

/** The pushed records and a field for each declared parameter. `search` finds the records instead;
 * not for a queued run: a search is kept for half an hour. */
export function ParamFields({ p, form, search }: { p: Pipeline; form: RunForm; search?: ReactNode }) {
  const error = form.show('records')
  return (
    <>
      {!form.later && search}
      {p.parameters.length === 0 && p.kind !== 'push' && form.extra === null && <p className="dim">This pipeline takes no parameters.</p>}
      {p.kind === 'push' && !form.found && (
        <Field>
          <FieldLabel htmlFor="records">
            records <span className="font-normal text-muted-foreground">required · JSON list of objects or strings</span>
          </FieldLabel>
          <Textarea
            id="records"
            className="mono"
            spellCheck={false}
            value={form.records}
            aria-invalid={Boolean(error)}
            aria-describedby={error ? 'records-hint records-err' : 'records-hint'}
            placeholder={'[\n  {"order_id": "ORD-2026-48211", "customer_id": 90311}\n]\n\nor\n\n["ORD-2026-48211", "ORD-2026-48212"]'}
            onChange={(e) => form.setRecords(e.target.value)}
          />
          <FieldDescription id="records-hint">
            {form.notes.records && <strong>{form.notes.records} </strong>}
            {form.parsed && (
              <>
                <strong>Pushes {describeRecords(form.parsed)}.</strong>{' '}
              </>
            )}
            Split into jobs of {plural(p.records_per_job!, 'record')}. Each job gets its share as <span className="mono">pushed_records</span>. Insert an example:{' '}
            <button type="button" className="copy" style={LINK} aria-label="Insert example objects" onClick={() => form.setRecords(EXAMPLE_RECORDS)}>
              objects
            </button>{' '}
            or{' '}
            <button type="button" className="copy" style={LINK} aria-label="Insert example strings" onClick={() => form.setRecords(EXAMPLE_STRINGS)}>
              strings
            </button>
          </FieldDescription>
          {error && (
            <FieldError id="records-err">
              {error}
            </FieldError>
          )}
        </Field>
      )}
      {p.parameters.length > 0 && (
        <div className="form-row">
          {p.parameters.map((x) => (
            <ParamField
              key={x.name}
              x={x}
              value={form.values[x.name]}
              sent={form.params[x.name]}
              note={form.notes[`p-${x.name}`]}
              empty={form.empties[x.name]}
              error={form.show(`p-${x.name}`)}
              onChange={(v) => form.setValue(x.name, v)}
            />
          ))}
        </div>
      )}
    </>
  )
}

/** The parameters of a pipeline that declares none, and those of an earlier run that were left out. */
export function ExtraParams({ p, form }: { p: Pipeline; form: RunForm }) {
  return (
    <>
      {form.extra !== null && (
        <Field>
          <FieldLabel htmlFor="extra-params">
            {p.kind === 'push' ? 'Other parameters' : 'Parameters'} <span className="font-normal text-muted-foreground">optional · JSON object</span>
          </FieldLabel>
          <Textarea
            id="extra-params"
            className="mono"
            spellCheck={false}
            value={form.extra}
            aria-invalid={Boolean(form.show('extra-params'))}
            aria-describedby="extra-params-hint"
            placeholder={'{"region": "eu"}'}
            onChange={(e) => form.setExtra(e.target.value)}
          />
          <Hint id="extra-params-hint" error={Boolean(form.show('extra-params'))}>
            {form.show('extra-params') ?? `${p.name} declares no parameters, so nothing checks these.`}
          </Hint>
        </Field>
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
  sent,
  note,
  empty,
  error,
  onChange,
}: {
  x: PipelineParameter
  value: string | boolean
  sent: unknown
  note?: string
  /** What the earlier run gave, where the field shows nothing. */
  empty?: string
  error?: string
  onChange: (v: string | boolean) => void
}) {
  const id = `p-${x.name}`
  const hasDefault = x.default !== undefined && !masked(x.default)
  // Given up, a list goes back to its default; an empty text field already means it.
  const unset = !hasDefault ? '' : isFlag(x) ? x.default === true : x.choices ? choiceValue(x, x.default) : ''
  // A checkbox has no way to show null.
  if (isFlag(x) && !unsetBool(x) && !empty) {
    return (
      <Field>
        <FieldTitle className="mono">{x.name}</FieldTitle>
        <Label htmlFor={id} className="font-normal">
          <Checkbox id={id} checked={Boolean(value)} onCheckedChange={onChange} />
          {x.description}
        </Label>
        {note && (
          <FieldDescription>
            <strong>{note}</strong>
          </FieldDescription>
        )}
      </Field>
    )
  }
  const got = x.type === 'datetime' && x.timezone && sent ? writtenIn(String(sent), x.timezone, x.text_format) : null
  // A list or an object can be long: it wraps, over the whole width of the form.
  const wide = !x.choices && (x.type === 'list' || x.type === 'dict')
  const placeholder = empty ?? (hasDefault ? `Default: ${shownText(x, x.default)}` : undefined)
  const common = {
    id,
    'aria-invalid': Boolean(error),
    'aria-describedby': `${id}-hint`,
  }
  return (
    <Field className={wide ? 'col-span-full' : undefined}>
      <FieldLabel htmlFor={id}>
        <span className="mono">{x.name}</span>
        <span className="font-normal text-muted-foreground">{x.required ? 'required' : 'optional'}</span>
      </FieldLabel>
      {isFlag(x) || x.choices ? (
        <Pick
          {...common}
          value={String(value)}
          onChange={onChange}
          options={
            isFlag(x)
              ? [{ value: '', label: empty ?? 'Not set' }, ...['true', 'false'].map((v) => ({ value: v, label: v }))]
              : [
                  ...(empty || (!x.required && x.default === undefined) ? [{ value: '', label: empty ?? 'Not set' }] : []),
                  ...(x.required && !value ? [{ value: '', label: 'Choose…' }] : []),
                  ...x.choices!.map((c) => ({ value: choiceKey(c), label: choiceLabel(x, c) })),
                ]
          }
        />
      ) : x.type === 'date' ? (
        <DateField {...common} name={x.name} value={String(value)} placeholder={placeholder ?? 'YYYY-MM-DD'} onChange={onChange} />
      ) : x.type === 'datetime' ? (
        <DateTimeField {...common} name={x.name} value={String(value)} placeholder={placeholder ?? 'YYYY-MM-DD HH:MM:SS'} onChange={onChange} />
      ) : wide ? (
        <Textarea {...common} className="mono max-h-40" spellCheck={false} value={String(value)} placeholder={placeholder} onChange={(e) => onChange(e.target.value)} />
      ) : (
        <Input
          {...common}
          inputMode={x.type === 'int' ? 'numeric' : x.type === 'float' ? 'decimal' : undefined}
          value={String(value)}
          placeholder={placeholder}
          onChange={(e) => onChange(e.target.value)}
        />
      )}
      <Hint error={Boolean(error)} id={`${id}-hint`}>
        {error ?? (
          <>
            {note && <strong>{note} </strong>}
            {empty && (
              <>
                <strong>Given as {empty === 'null' ? empty : empty.toLowerCase()}, as in that run.</strong>{' '}
                <button type="button" className="copy" style={LINK} aria-label={`${hasDefault ? 'Use the default' : 'Leave out'}: ${x.name}`} onClick={() => onChange(unset)}>
                  {hasDefault ? 'Use the default' : 'Leave it out'}
                </button>{' '}
              </>
            )}
            {x.description} {!x.choices && (x.type === 'int' || x.type === 'float') ? `(${x.type})` : ''}
            {x.type === 'datetime' && Boolean(sent) && <span className="num block">Sent as {String(sent)}</span>}
            {got && (
              <span className="num block whitespace-pre-wrap wrap-anywhere">
                The pipeline gets <span className="inline-block">{got}</span> ({x.timezone})
              </span>
            )}
            {x.type === 'list' && 'Commas or new lines between the items; quote a number to send it as text.'}
            {x.type === 'list' && Array.isArray(sent) && sent.length > 0 && <strong className="num block">{plural(sent.length, 'item')}</strong>}
          </>
        )}
      </Hint>
    </Field>
  )
}

/** Both limits, each named by what it counts. */
export function LimitFields({ p, form }: { p: Pipeline | undefined; form: RunForm }) {
  const own = (n: number | null | undefined, computed: boolean | undefined) => (computed ? 'The pipeline decides' : n ? `Pipeline default: ${num(n)}` : 'No limit')
  return (
    <div className="form-row">
      <LimitField
        id="rate"
        label="Job rate limit"
        unit="jobs per minute"
        hint="How fast jobs are sent to the workers."
        placeholder={own(p?.rate_limit, p?.computes_rate_limit)}
        value={form.rate}
        error={form.show('rate')}
        onChange={form.setRate}
      />
      <LimitField
        id="record-rate"
        label="Record rate limit"
        unit="records per minute"
        hint="How fast records reach the destination, all workers together."
        placeholder={own(p?.record_rate_limit, p?.computes_record_rate_limit)}
        value={form.recordRate}
        error={form.show('record-rate')}
        onChange={form.setRecordRate}
      />
    </div>
  )
}

/** One limit. `empty`: what leaving it empty means. */
export function LimitField({
  id,
  label,
  unit,
  hint,
  placeholder,
  value,
  error,
  empty = 'Empty: the pipeline’s own. 0: no limit.',
  onChange,
}: {
  id: string
  label: string
  unit: string
  hint: string
  placeholder: string
  value: string
  error?: string
  empty?: string
  onChange: (v: string) => void
}) {
  return (
    <Field>
      <FieldLabel htmlFor={id}>
        {label} <span className="font-normal text-muted-foreground">{unit}</span>
      </FieldLabel>
      <Input
        id={id}
        inputMode="decimal"
        placeholder={placeholder}
        value={value}
        aria-invalid={Boolean(error)}
        aria-describedby={`${id}-hint`}
        onChange={(e) => onChange(e.target.value)}
      />
      <Hint id={`${id}-hint`} error={Boolean(error)}>
        {error ?? `${hint} ${empty}`}
      </Hint>
    </Field>
  )
}

export function WhenField({ form }: { form: RunForm }) {
  const error = form.show('when')
  return (
    <Field>
      <FieldLabel htmlFor="when">Start at</FieldLabel>
      <Input
        id="when"
        type="datetime-local"
        value={form.when}
        aria-invalid={Boolean(error)}
        aria-describedby="when-hint"
        onChange={(e) => form.setWhen(e.target.value)}
      />
      <Hint id="when-hint" error={Boolean(error)}>
        {error ?? 'Your local time. The run uses the deployment’s mode.'}
      </Hint>
    </Field>
  )
}

export function ReasonField({ form }: { form: RunForm }) {
  const error = form.show('reason')
  return (
    <Field>
      <FieldLabel htmlFor="reason">
        Reason <span className="font-normal text-muted-foreground">optional</span>
      </FieldLabel>
      <Textarea
        id="reason"
        rows={2}
        placeholder="e.g. Re-run the EU tenant after the CRM fix, INC-2291"
        value={form.reason}
        aria-invalid={Boolean(error)}
        aria-describedby="reason-hint"
        onChange={(e) => form.setReason(e.target.value)}
      />
      <Hint id="reason-hint" error={Boolean(error)}>
        {error ?? `Why this run is started. Shown on the execution; up to ${REASON_MAX} characters.`}
      </Hint>
    </Field>
  )
}
