// PREVIEW: Archaeologist on sample data, to show how it will look. Not wired to an API.
import { useState } from 'react'
import { CircleAlert, CircleCheck, Search } from 'lucide-react'
import { num } from '../lib/format'
import './archaeologist.css'

const SOURCES = [
  { name: 'orders_archive', at: 'https://es-archive:9200', index: 'orders-*' },
  { name: 'crm_elastic', at: 'https://es-crm:9200', index: 'customers' },
]
const QUERY = `{
  "bool": {
    "filter": [
      {"term": {"status": "failed"}},
      {"range": {"@timestamp": {"gte": "2026-12-20", "lt": "2026-12-23"}}}
    ]
  }
}`
const COUNTRY = ['DE', 'FR', 'IL', 'DE', 'ES']
const SAMPLES = COUNTRY.map((c, i) => ({
  order_id: `ORD-2026-${48211 + i * 37}`,
  status: 'failed',
  country: c,
  total: [129.9, 54, 310.25, 18.4, 77][i],
  '@timestamp': `2026-12-2${i % 3}T0${i + 2}:14:0${i}Z`,
}))
export const FOUND = 12480

export function Archaeologist({ perJob, onFound }: { perJob: number; onFound: (n: number | null) => void }) {
  const [source, setSource] = useState('')
  const [index, setIndex] = useState('')
  const [idField, setIdField] = useState('')
  const [query, setQuery] = useState('')
  const [found, setFound] = useState(false)
  const [open, setOpen] = useState(-1)
  const change = (set: (v: string) => void) => (e: { target: { value: string } }) => {
    set(e.target.value)
    setFound(false)
    onFound(null)
  }
  const s = SOURCES.find((x) => x.name === source)
  return (
    <div className="arch">
      <div className="form-row">
        <div className="field">
          <label htmlFor="arch-source">Elasticsearch source <span className="req">required</span></label>
          <select id="arch-source" className="select" value={source} onChange={change(setSource)}>
            <option value="">Choose a source…</option>
            {SOURCES.map((x) => <option key={x.name}>{x.name}</option>)}
          </select>
          <span className="hint">{s ? s.at : 'The ones your project defines. Its address and login are used.'}</span>
        </div>
        <div className="field">
          <label htmlFor="arch-index">Index <span className="req">required</span></label>
          <input id="arch-index" className="input mono" value={index} placeholder={s?.index ?? 'orders-*'} onChange={change(setIndex)} />
          <span className="hint">A name or a pattern, e.g. orders-*.</span>
        </div>
      </div>
      <div className="field">
        <label htmlFor="arch-id">ID field <span className="req">required</span></label>
        <input id="arch-id" className="input mono" value={idField} placeholder="order_id" onChange={change(setIdField)} />
        <span className="hint">The field of each document to push, e.g. order_id or customer.id. _id is the document’s own ID.</span>
      </div>
      <div className="field">
        <label htmlFor="arch-query">Query <span className="req">Elasticsearch query · JSON</span></label>
        <textarea id="arch-query" className="textarea" spellCheck={false} value={query} placeholder={'{"term": {"status": "failed"}}'} onChange={change(setQuery)} />
      </div>
      <div>
        <button type="button" className="btn" disabled={!source || !index || !idField || !query} onClick={() => { setFound(true); onFound(FOUND) }}>
          <Search size={14} /> {found ? 'Search again' : 'Find records'}
        </button>
      </div>
      {found && (
        <section className="arch-found" aria-labelledby="arch-h">
          <div className="arch-count">
            <CircleCheck size={18} />
            <div>
              <h3 id="arch-h">{num(FOUND)} records to reflow</h3>
              <p>{num(12533)} documents match. {num(41)} repeat an ID and are pushed once, {num(12)} have no {idField} and are left out.</p>
            </div>
          </div>
          <div className="arch-samples">
            <h4>5 samples</h4>
            <div className="table-wrap">
              <table className="table">
                <thead><tr><th>{idField} (pushed)</th><th>Document</th></tr></thead>
                <tbody>
                  {SAMPLES.map((d, i) => (
                    <tr key={d.order_id} className="clickable" onClick={() => setOpen(open === i ? -1 : i)}>
                      <td className="mono primary-cell">{d.order_id}</td>
                      <td>{open === i ? <pre className="code code-wrap">{JSON.stringify(d, null, 2)}</pre> : <button type="button" className="arch-doc mono">{JSON.stringify(d)}</button>}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </div>
          <div className="callout callout-info">
            <CircleAlert size={16} />
            <div>Nothing has started. Approving pushes exactly these {num(FOUND)} records, in {num(Math.ceil(FOUND / perJob))} jobs. Documents that change after this search do not change the list.</div>
          </div>
        </section>
      )}
    </div>
  )
}

export const TEST_QUERY = QUERY
