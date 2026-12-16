import { useState } from 'react'
import { Link } from 'react-router-dom'
import { CircleCheck, Eye, EyeOff } from 'lucide-react'
import { Crumbs } from '../components/Crumbs'
import { useToast } from '../components/overlays'

export function Settings() {
  const toast = useToast()
  const [url, setUrl] = useState('https://reflowfy-api.prod-eu.internal')
  const [token, setToken] = useState('')
  const [show, setShow] = useState(false)
  const [tested, setTested] = useState<null | 'ok' | 'fail' | 'busy'>(null)
  const [refresh, setRefresh] = useState('2')
  const [tz, setTz] = useState('local')

  const urlErr = url && !/^https?:\/\/[^\s/]+/.test(url) ? 'Enter the API’s base URL, starting with https://' : ''

  return (
    <>
      <Crumbs title="Settings" items={[{ label: 'Settings' }]} />
      <div className="page-head">
        <div>
          <h1>Settings</h1>
          <p>How this console reaches the Reflowfy API. Stored in this browser only.</p>
        </div>
      </div>

      <div className="settings">
        <nav className="settings-nav" aria-label="Settings sections">
          <a href="#connection">Connection</a>
          <a href="#display">Display</a>
          <a href="#about">About</a>
        </nav>
        <div style={{ display: 'grid', gap: 24 }}>
          <section className="panel" id="connection" aria-labelledby="h-conn">
            <div className="panel-head">
              <h2 id="h-conn">Connection</h2>
            </div>
            <div className="form-section">
              <div className="field">
                <label htmlFor="api-url">API base URL</label>
                <input id="api-url" className="input" value={url} aria-invalid={Boolean(urlErr)} onChange={(e) => setUrl(e.target.value)} />
                {urlErr ? <span className="err">{urlErr}</span> : <span className="hint">The public API service. It forwards management calls to the manager.</span>}
              </div>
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
                <dd>Mock build: synthetic data, no requests leave the browser</dd>
                <dt>API</dt>
                <dd>reflowfy 1.1.14 (mock)</dd>
                <dt>Needs from the API</dt>
                <dd>
                  <span className="mono">GET /executions</span> (list), job detail, response models and live events: planned, see{' '}
                  <Link to="/executions">Executions</Link> for what they drive.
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
