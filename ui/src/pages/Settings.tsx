import { useState } from 'react'
import { CircleCheck, Eye, EyeOff } from 'lucide-react'
import { Crumbs } from '../components/Crumbs'
import { useToast } from '../components/overlays'
import { setLevel, useStore } from '../api/store'
import { LEVEL_LABEL, useKibanaUrl } from '../components/levels'

export function Settings() {
  const toast = useToast()
  const level = useStore((s) => s.level)
  const source = useStore((s) => s.source)
  const config = useStore((s) => s.config)
  const kibana = useKibanaUrl()
  const [token, setToken] = useState('')
  const [show, setShow] = useState(false)
  const [tested, setTested] = useState<null | 'ok' | 'fail' | 'busy'>(null)
  const [refresh, setRefresh] = useState('2')
  const [tz, setTz] = useState('local')

  const urlErr = ''

  return (
    <>
      <Crumbs title="Settings" items={[{ label: 'Settings' }]} />
      <div className="page-head">
        <div>
          <h1>Settings</h1>
          <p>Your session, what this deployment has turned on, and display preferences.</p>
        </div>
      </div>

      <div className="settings">
        <nav className="settings-nav" aria-label="Settings sections">
          <a href="#connection">Session</a>
          <a href="#data">Data</a>
          <a href="#display">Display</a>
          <a href="#about">About</a>
        </nav>
        <div style={{ display: 'grid', gap: 24 }}>
          <section className="panel" id="connection" aria-labelledby="h-conn">
            <div className="panel-head">
              <h2 id="h-conn">Session</h2>
            </div>
            <div className="form-section">
              <dl className="kv">
                <dt>API</dt>
                <dd>
                  This page is served by the api, so it talks to it on the same address. No URL to set.
                </dd>
              </dl>
              <div className="field">
                <label htmlFor="api-token">
                  API token <span className="req">REFLOWFY_API_TOKEN · leave empty if auth is off</span>
                </label>
                <div style={{ display: 'flex', gap: 8 }}>
                  <input
                    id="api-token"
                    className="input mono"
                    type={show ? 'text' : 'password'}
                    autoComplete="off"
                    value={token}
                    onChange={(e) => setToken(e.target.value)}
                    placeholder="Sent as Authorization: Bearer …"
                  />
                  <button type="button" className="btn btn-icon" aria-label={show ? 'Hide token' : 'Show token'} onClick={() => setShow((s) => !s)}>
                    {show ? <EyeOff size={16} /> : <Eye size={16} />}
                  </button>
                </div>
                <span className="hint">Every route but /health and /metrics needs it when set on the server. Rejections never echo the token.</span>
              </div>
              <div style={{ display: 'flex', gap: 12, alignItems: 'center' }}>
                <button
                  className="btn"
                  disabled={Boolean(urlErr) || tested === 'busy'}
                  onClick={() => {
                    setTested('busy')
                    window.setTimeout(() => setTested('ok'), 700)
                  }}
                >
                  {tested === 'busy' ? 'Testing…' : 'Test connection'}
                </button>
                {tested === 'ok' && (
                  <span style={{ color: 'var(--ok)', display: 'inline-flex', gap: 6, alignItems: 'center', fontWeight: 600, fontSize: 13 }}>
                    <CircleCheck size={15} /> Mock API answered: reflowfy-api 1.1.14, healthy
                  </span>
                )}
                <button className="btn btn-primary" style={{ marginLeft: 'auto' }} disabled={Boolean(urlErr)} onClick={() => toast('ok', 'Connection saved for this browser.')}>
                  Save
                </button>
              </div>
            </div>
          </section>

          <section className="panel" id="data" aria-labelledby="h-data">
            <div className="panel-head">
              <h2 id="h-data">Data</h2>
              <span className="meta">from GET /analytics/status</span>
            </div>
            <div className="form-section">
              <div className="field">
                <span className="label">What this deployment has on</span>
                <div className="segmented" role="group" aria-label="Data level">
                  {(['live', 'history', 'telemetry'] as const).map((l) => (
                    <button key={l} type="button" aria-pressed={level === l} onClick={() => setLevel(l)}>
                      {LEVEL_LABEL[l]}
                    </button>
                  ))}
                </div>
                <span className="hint">
                  Mock only: switch to see each screen as a deployment without ClickHouse, with history, or with telemetry too.
                </span>
              </div>
              <table className="table">
                <thead>
                  <tr>
                    <th scope="col">Level</th>
                    <th scope="col">Turned on with</th>
                    <th scope="col">Adds</th>
                  </tr>
                </thead>
                <tbody>
                  <tr>
                    <td>Live only</td>
                    <td className="mono">nothing extra</td>
                    <td>What runs now and the last ~24 h, every action</td>
                  </tr>
                  <tr>
                    <td>History</td>
                    <td className="mono">analytics.enabled + clickhouse.url</td>
                    <td>30 days of runs, the errors explorer, slowest steps, trends</td>
                  </tr>
                  <tr>
                    <td>Telemetry</td>
                    <td className="mono">telemetry.enabled</td>
                    <td>Job traces, CPU and memory of each process, log lines dropped</td>
                  </tr>
                </tbody>
              </table>
              <dl className="kv">
                <dt>Logs</dt>
                <dd>
                  {kibana ? (
                    <>
                      Kibana at <span className="mono">{kibana}</span> (KIBANA_URL on the API)
                    </>
                  ) : (
                    'KIBANA_URL is not set on the API, so the “View logs” links are hidden.'
                  )}
                </dd>
                <dt>Retention</dt>
                <dd>History 30 days · failed runs stay retryable in Postgres for 7 days</dd>
              </dl>
            </div>
          </section>

          <section className="panel" id="display" aria-labelledby="h-display">
            <div className="panel-head">
              <h2 id="h-display">Display</h2>
            </div>
            <div className="form-section">
              <div className="form-row">
                <div className="field">
                  <label htmlFor="refresh">Live refresh</label>
                  <select id="refresh" className="select" value={refresh} onChange={(e) => setRefresh(e.target.value)}>
                    <option value="2">Every 2 seconds</option>
                    <option value="10">Every 10 seconds</option>
                    <option value="0">Off (refresh by hand)</option>
                  </select>
                  <span className="hint">Boards poll the manager; paused while this tab is hidden.</span>
                </div>
                <div className="field">
                  <label htmlFor="tz">Times</label>
                  <select id="tz" className="select" value={tz} onChange={(e) => setTz(e.target.value)}>
                    <option value="local">Local time ({Intl.DateTimeFormat().resolvedOptions().timeZone})</option>
                    <option value="utc">UTC</option>
                  </select>
                </div>
              </div>
            </div>
          </section>

          <section className="panel" id="about" aria-labelledby="h-about">
            <div className="panel-head">
              <h2 id="h-about">About this console</h2>
            </div>
            <div className="panel-body">
              <dl className="kv">
                <dt>Console</dt>
                <dd>
                  {source === 'live'
                    ? 'Live: every screen reads this deployment through its API'
                    : 'Demo: no API answered GET /config, so the data is synthetic and nothing leaves the browser'}
                </dd>
                <dt>API</dt>
                <dd>{source === 'live' ? `reflowfy-api ${config?.version ?? '…'}${config?.auth ? ' · token required' : ' · no token set'}` : 'none'}</dd>
                <dt>Not reported yet</dt>
                <dd>
                  Per-step records, how a run was started and the DLQ reason: planned, see{' '}
                  <span className="mono">ui/BACKEND_GAPS.md</span>.
                </dd>
                <dt>Shortcuts</dt>
                <dd>
                  <kbd>Ctrl K</kbd> or <kbd>/</kbd> search · <kbd>Esc</kbd> closes dialogs and drawers
                </dd>
              </dl>
            </div>
          </section>
        </div>
      </div>
    </>
  )
}
