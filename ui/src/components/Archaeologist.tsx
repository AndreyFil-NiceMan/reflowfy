// Archaeologist: find a push pipeline's records in Elasticsearch instead of pasting them. A side
// panel of three steps; what the last one approves is loaded into the run form (lib/runForm.ts).
import { useState, type FormEvent, type ReactNode } from 'react'
import { createPortal } from 'react-dom'
import { Check, CircleAlert, CircleCheck, Pencil, Search } from 'lucide-react'
import { failure, searchRecords } from '../api/store'
import type { FoundRecords, SearchableSource } from '../api/schema'
import type { Pipeline } from '../api/types'
import { num } from '../lib/format'
import { Drawer } from './overlays'
import { Field, FieldDescription, FieldLabel } from '@/components/ui/field'
import { Input } from '@/components/ui/input'
import { Button } from '@/components/ui/button'
import { Textarea } from '@/components/ui/textarea'
import { Alert, AlertDescription } from '@/components/ui/alert'
import { Hint, Pick } from './controls'

const STEPS = ['Where to look', 'Which documents', 'Check and load']
const records = (n: number) => `${num(n)} ${n === 1 ? 'record' : 'records'}`

/** The query as typed, or why it is not one. */
function readQuery(text: string): { query: Record<string, unknown> | null; error: string } {
  try {
    let rounded = false
    const j: unknown = JSON.parse(text, (_, v: unknown) => {
      if (Number.isInteger(v) && !Number.isSafeInteger(v)) rounded = true
      return v
    })
    if (rounded) return { query: null, error: 'A number here is too long for a browser, which would round it. Put it in quotes: "4611686018427387905".' }
    if (typeof j === 'object' && j !== null && !Array.isArray(j)) return { query: j as Record<string, unknown>, error: '' }
    return { query: null, error: 'The query must be a JSON object, e.g. {"term": {"status": "failed"}}.' }
  } catch (e) {
    return { query: null, error: `Not valid JSON: ${(e as Error).message}` }
  }
}

interface Props {
  p: Pipeline
  sources: SearchableSource[]
  open: boolean
  onClose: () => void
  /** What the form holds now, if it came from here. */
  loaded: FoundRecords | null
  onLoad: (found: FoundRecords) => void
}

export function Archaeologist({ p, sources, open, onClose, loaded, onLoad }: Props) {
  const [step, setStep] = useState(0)
  const [source, setSource] = useState('')
  const [index, setIndex] = useState('')
  const [idField, setIdField] = useState('')
  const [query, setQuery] = useState('')
  const [found, setFound] = useState<FoundRecords | null>(null)
  const [error, setError] = useState('')
  const [busy, setBusy] = useState(false)

  const choose = (name: string) => {
    const own = (n: string) => sources.find((s) => s.name === n)?.index ?? ''
    // The source's own index is a start, unless one was typed.
    if (index === '' || index === own(source)) setIndex(own(name).includes('{') ? '' : own(name))
    setSource(name)
  }

  const find = async () => {
    const read = readQuery(query)
    setError(read.error)
    if (!read.query) return
    setBusy(true)
    try {
      // The search this one replaces is closed, unless its records are the ones loaded.
      const replaces = found && found.pit_id !== loaded?.pit_id ? { source: found.source, pit_id: found.pit_id } : null
      setFound(null)
      setFound(await searchRecords({ source, index: index.trim(), id_field: idField.trim(), query: read.query, replaces }))
      setStep(2)
    } catch (e) {
      setError(failure(e))
    }
    setBusy(false)
  }

  const next = (ev: FormEvent) => {
    ev.preventDefault()
    // The panel sits in the run's form for React, and only there.
    ev.stopPropagation()
    if (step === 0) setStep(1)
    else if (step === 1) void find()
    else if (found) {
      onLoad(found)
      onClose()
    }
  }

  const said: ReactNode[] = [`${source} · ${index} · ${idField}`, query.replace(/\s+/g, ' ')]
  const bodies = [
    <>
      <Field>
        <FieldLabel htmlFor="arch-source">Elasticsearch source</FieldLabel>
        <Pick
          id="arch-source"
          value={source}
          onChange={choose}
          options={[
            { value: '', label: 'Choose a source…' },
            ...sources.map((s) => ({ value: s.name, label: s.kind === 'pipeline' && !s.name.endsWith(' (pipeline)') ? `${s.name} (pipeline)` : s.name })),
          ]}
        />
        <FieldDescription>{sources.find((s) => s.name === source)?.url ?? 'The Elasticsearch sources your project defines.'}</FieldDescription>
      </Field>
      <div className="arch-two">
        <Field>
          <FieldLabel htmlFor="arch-index">Index</FieldLabel>
          <Input id="arch-index" className="mono" required value={index} placeholder="orders-*" onChange={(e) => setIndex(e.target.value)} />
          <FieldDescription>A name or a pattern.</FieldDescription>
        </Field>
        <Field>
          <FieldLabel htmlFor="arch-id">ID field</FieldLabel>
          <Input id="arch-id" className="mono" required value={idField} placeholder="order_id" onChange={(e) => setIdField(e.target.value)} />
          <FieldDescription>Its value is pushed, as <span className="mono">{`{"${idField.trim() || 'order_id'}": …}`}</span>.</FieldDescription>
        </Field>
      </div>
      <Button type="submit" disabled={!source || !index.trim() || !idField.trim()}>
        Next: write the query
      </Button>
    </>,
    <>
      <Field>
        <FieldLabel htmlFor="arch-query">
          Query <span className="font-normal text-muted-foreground">Elasticsearch JSON</span>
        </FieldLabel>
        <Textarea
          id="arch-query"
          className="mono min-h-52"
          spellCheck={false}
          readOnly={busy}
          value={query}
          placeholder={'{"term": {"status": "failed"}}'}
          aria-invalid={Boolean(error)}
          aria-describedby="arch-query-hint"
          onChange={(e) => {
            setQuery(e.target.value)
            setError('')
          }}
        />
        <Hint id="arch-query-hint" error={Boolean(error)} role={error ? 'alert' : undefined}>
          {error || 'Searching only reads.'}
        </Hint>
      </Field>
      <Button type="submit" disabled={busy || !query.trim()}>
        <Search /> {busy ? 'Searching…' : 'Find records'}
      </Button>
    </>,
    found && <Found found={found} />,
  ]

  return createPortal(
    <Drawer onTop open={open} onClose={onClose} title="Archaeologist" sub={`Find records in Elasticsearch for ${p.name}`}>
      {sources.length === 0 ? (
        <Alert>
          <CircleAlert size={16} />
          <AlertDescription>
            <strong>No Elasticsearch source to search.</strong> Add a function to <span className="mono">sources/</span> that returns an{' '}
            <span className="mono">elastic_source(…)</span>, is annotated <span className="mono">-&gt; BaseSource</span> and needs no arguments.
          </AlertDescription>
        </Alert>
      ) : (
        <form onSubmit={next} noValidate>
          <ol className="arch-steps">
            {STEPS.map((name, i) => {
              const state = i < step ? 'done' : i === step ? 'now' : 'next'
              return (
                <li key={name} data-state={state} aria-current={state === 'now' ? 'step' : undefined}>
                  <span className="arch-dot" aria-hidden="true">
                    {state === 'done' ? <Check size={14} /> : i + 1}
                  </span>
                  <div className="arch-step">
                    <div className="arch-step-head">
                      <h3>{name}</h3>
                      {state === 'done' && (
                        <Button type="button" variant="outline" size="sm" aria-label={`Change: ${name}`} disabled={busy} onClick={() => setStep(i)}>
                          <Pencil /> Change
                        </Button>
                      )}
                    </div>
                    {state === 'done' && <p className="mono arch-said">{said[i]}</p>}
                    {state === 'now' && <div className="arch-form">{bodies[i]}</div>}
                  </div>
                </li>
              )
            })}
          </ol>
        </form>
      )}
    </Drawer>,
    document.body,
  )
}

/** The third step: how many records, the first IDs, and the button that loads them. */
function Found({ found }: { found: FoundRecords }) {
  const { documents, repeated, without_id, id_field, samples } = found
  const none = found.records === 0
  return (
    <>
      <div className="arch-count" data-none={none || undefined}>
        {none ? <CircleAlert size={20} /> : <CircleCheck size={20} />}
        <div>
          <strong>{none ? 'No records found' : `${records(found.records)} to load`}</strong>
          <p>
            {num(documents)} {documents === 1 ? 'document matches' : 'documents match'}.
            {repeated > 0 && ` ${num(repeated)} repeated ${repeated === 1 ? 'ID is' : 'IDs are'} loaded once.`}
            {without_id > 0 && ` ${num(without_id)} ${without_id === 1 ? 'has' : 'have'} no ${id_field} and ${without_id === 1 ? 'is' : 'are'} left out.`}
          </p>
        </div>
      </div>
      {!none && (
        <>
          <Samples found={found} title={samples.length < found.records ? `First ${samples.length} ${id_field} values` : `${id_field} values`} />
          <div className="arch-go">
            <Button type="submit">
              <Check /> Approve and load {records(found.records)}
            </Button>
          </div>
        </>
      )}
    </>
  )
}

function Samples({ found, title }: { found: FoundRecords; title: string }) {
  return (
    <div className="arch-samples">
      <h4 id="arch-samples">{title}</h4>
      <ul className="mono" aria-labelledby="arch-samples">
        {found.samples.map((id) => (
          <li key={id}>{id}</li>
        ))}
      </ul>
    </div>
  )
}
