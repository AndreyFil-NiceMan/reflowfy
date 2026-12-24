// PREVIEW: Archaeologist on sample data, to show how it will look. Not wired to an API.
// `ArchaeologistPanel` is the side panel, `ArchaeologistModal` the same three steps in a modal.
import { useState, type ReactNode } from 'react'
import { ArrowLeft, Check, CircleCheck, Pencil, Play, Search } from 'lucide-react'
import type { Pipeline } from '../api/types'
import { num } from '../lib/format'
import { Dialog, Drawer } from './overlays'
import './archaeologist.css'

const SOURCES = [
  { name: 'orders_archive', at: 'https://es-archive:9200', index: 'orders-*' },
  { name: 'crm_elastic', at: 'https://es-crm:9200', index: 'customers' },
]
const SAMPLES = ['DE', 'FR', 'IL', 'DE', 'ES'].map((country, i) => ({
  order_id: `ORD-2026-${48211 + i * 37}`,
  status: 'failed',
  country,
  total: [129.9, 54, 310.25, 18.4, 77][i],
  '@timestamp': `2026-12-2${i % 3}T0${i + 2}:14:0${i}Z`,
}))
const FOUND = 12480
const STEPS = ['Where to look', 'Which documents', 'Check and start']

interface Props {
  p: Pipeline
  params: Record<string, unknown>
  open: boolean
  onClose: () => void
}

function useDig(p: Pipeline) {
  const [step, setStep] = useState(0)
  const [source, setSource] = useState('')
  const [index, setIndex] = useState('')
  const [idField, setIdField] = useState('')
  const [query, setQuery] = useState('')
  const [sample, setSample] = useState(0)
  return { p, step, setStep, source, setSource, index, setIndex, idField, setIdField, query, setQuery, sample, setSample }
}
type Dig = ReturnType<typeof useDig>
const ready = (d: Dig) => [Boolean(d.source && d.index && d.idField), Boolean(d.query.trim()), true][d.step]

function Where({ d }: { d: Dig }) {
  const s = SOURCES.find((x) => x.name === d.source)
  return (
    <>
      <div className="field">
        <label htmlFor="arch-source">Elasticsearch source</label>
        <select id="arch-source" className="select" value={d.source} onChange={(e) => d.setSource(e.target.value)}>
          <option value="">Choose a source…</option>
          {SOURCES.map((x) => <option key={x.name}>{x.name}</option>)}
        </select>
        <span className="hint">{s ? s.at : 'The Elasticsearch sources your project defines.'}</span>
      </div>
      <div className="arch-two">
        <div className="field">
          <label htmlFor="arch-index">Index</label>
          <input id="arch-index" className="input mono" value={d.index} placeholder={s?.index ?? 'orders-*'} onChange={(e) => d.setIndex(e.target.value)} />
          <span className="hint">A name or a pattern.</span>
        </div>
        <div className="field">
          <label htmlFor="arch-id">ID field</label>
          <input id="arch-id" className="input mono" value={d.idField} placeholder="order_id" onChange={(e) => d.setIdField(e.target.value)} />
          <span className="hint">Pushed for each document.</span>
        </div>
      </div>
    </>
  )
}

function Which({ d }: { d: Dig }) {
  return (
    <div className="field">
      <label htmlFor="arch-query">Query <span className="req">Elasticsearch JSON</span></label>
      <textarea id="arch-query" className="textarea arch-query" spellCheck={false} value={d.query} placeholder={'{"term": {"status": "failed"}}'} onChange={(e) => d.setQuery(e.target.value)} />
      <span className="hint">Searching only reads. Nothing starts until you approve.</span>
    </div>
  )
}

function Review({ d, params }: { d: Dig; params: Record<string, unknown> }) {
  const others = Object.entries(params).filter(([k]) => k !== 'records')
  return (
    <>
      <div className="arch-count">
        <CircleCheck size={20} />
        <div>
          <strong>{num(FOUND)} records to reflow</strong>
          <p>{num(12533)} documents match. 41 repeat an ID and are pushed once. 12 have no {d.idField} and are left out.</p>
        </div>
      </div>
      <div className="arch-samples">
        <h4>5 samples</h4>
        <ul>
          {SAMPLES.map((x, i) => (
            <li key={x.order_id}>
              <button type="button" aria-expanded={d.sample === i} onClick={() => d.setSample(d.sample === i ? -1 : i)}>
                <span className="mono arch-key">{x.order_id}</span>
                <span className="mono arch-line">{x.country} · {x.total} · {x['@timestamp']}</span>
              </button>
              {d.sample === i && <pre className="code code-wrap">{JSON.stringify(x, null, 2)}</pre>}
            </li>
          ))}
        </ul>
      </div>
      <dl className="kv arch-run">
        <dt>Starts</dt>
        <dd>{d.p.name}, {num(Math.ceil(FOUND / (d.p.records_per_job ?? 100)))} jobs</dd>
        <dt>Parameters</dt>
        <dd className="mono">{others.map(([k, v]) => `${k}=${String(v)}`).join(', ') || 'none'}</dd>
      </dl>
    </>
  )
}

const BODY = [Where, Which, Review] as const

function Next({ d }: { d: Dig }) {
  if (d.step === 2)
    return <button type="button" className="btn btn-primary"><Play size={15} /> Approve and start {num(FOUND)}</button>
  return (
    <button type="button" className="btn btn-primary" disabled={!ready(d)} onClick={() => d.setStep(d.step + 1)}>
      {d.step === 1 && <Search size={14} />} {d.step === 0 ? 'Next: write the query' : 'Find records'}
    </button>
  )
}

/** The three steps below each other: a finished one folds to a line that can be changed. */
export function ArchaeologistPanel({ p, params, open, onClose }: Props) {
  const d = useDig(p)
  const said: ReactNode[] = [<>{d.source} · {d.index} · {d.idField}</>, <>{d.query.replace(/\s+/g, ' ')}</>, null]
  return (
    <Drawer open={open} onClose={onClose} title="Archaeologist" sub={`Find records in Elasticsearch and push them to ${p.name}`}>
      <ol className="arch-steps">
        {STEPS.map((name, i) => {
          const Body = BODY[i]
          const state = i < d.step ? 'done' : i === d.step ? 'now' : 'next'
          return (
            <li key={name} data-state={state} aria-current={state === 'now' ? 'step' : undefined}>
              <span className="arch-dot" aria-hidden="true">{state === 'done' ? <Check size={14} /> : i + 1}</span>
              <div className="arch-step">
                <div className="arch-step-head">
                  <h3>{name}</h3>
                  {state === 'done' && (
                    <button type="button" className="btn btn-sm" onClick={() => d.setStep(i)}><Pencil size={12} /> Change</button>
                  )}
                </div>
                {state === 'done' && <p className="mono arch-said">{said[i]}</p>}
                {state === 'now' && (
                  <div className="arch-form">
                    <Body d={d} params={params} />
                    <div className={i === 2 ? 'arch-go' : undefined}><Next d={d} /></div>
                  </div>
                )}
              </div>
            </li>
          )
        })}
      </ol>
    </Drawer>
  )
}

/** The same steps one at a time in the middle of the screen. */
export function ArchaeologistModal({ p, params, open, onClose }: Props) {
  const d = useDig(p)
  const Body = BODY[d.step]
  return (
    <Dialog
      open={open}
      onClose={onClose}
      className="dialog arch-modal"
      title="Archaeologist"
      footer={
        <>
          {d.step > 0 ? (
            <button type="button" className="btn arch-back" onClick={() => d.setStep(d.step - 1)}><ArrowLeft size={14} /> Back</button>
          ) : (
            <button type="button" className="btn arch-back" onClick={onClose}>Cancel</button>
          )}
          <Next d={d} />
        </>
      }
    >
      <ol className="arch-bar">
        {STEPS.map((name, i) => (
          <li key={name} data-state={i < d.step ? 'done' : i === d.step ? 'now' : 'next'} aria-current={i === d.step ? 'step' : undefined}>
            <span className="arch-dot" aria-hidden="true">{i < d.step ? <Check size={14} /> : i + 1}</span>
            <span>{name}</span>
          </li>
        ))}
      </ol>
      <div className="arch-form">
        <Body d={d} params={params} />
      </div>
    </Dialog>
  )
}
