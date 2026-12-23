import { useState } from 'react'
import { Check as Tick, CircleAlert, CircleCheck, Eye, EyeOff } from 'lucide-react'
import { Crumbs } from '../components/Crumbs'
import { useToast } from '../components/overlays'
import { checkApi, refusal, setLevel, signIn, useStore } from '../api/store'
import { applyMainColor, MAIN_COLORS, saveMainColor, savedMainColor } from '../lib/mainColor'
import { LEVEL_LABEL, useKibanaUrl } from '../components/levels'

type Check = { state: 'idle' | 'busy' } | { state: 'ok' | 'fail'; text: string }

const SECTIONS = [
  ['connection', 'Session'],
  ['appearance', 'Appearance'],
  ['data', 'Data'],
  ['about', 'About'],
] as const

/** The API behind this page, asked for real: with the token typed here, else the tab's own. */
function Session() {
  const toast = useToast()
  const config = useStore((s) => s.config)
  const demo = useStore((s) => s.source === 'mock')
  const [token, setToken] = useState('')
  const [show, setShow] = useState(false)
  const [check, setCheck] = useState<Check>({ state: 'idle' })
  const typed = token.trim()

  const run = async (fn: () => Promise<{ version: string }>, done?: () => void) => {
    setCheck({ state: 'busy' })
    try {
      setCheck({ state: 'ok', text: `reflowfy-api ${(await fn()).version} answered` })
      done?.()
    } catch (err) {
      setCheck({ state: 'fail', text: refusal(err) })
    }
  }

  return (
    <section className="panel" id="connection" aria-labelledby="h-conn">
      <div className="panel-head">
        <h2 id="h-conn">Session</h2>
      </div>
      <div className="form-section">
        <dl className="kv">
          <dt>API</dt>
          <dd>{demo ? 'None behind this page: it shows demo data.' : 'This page is served by the API, so it talks to it on the same address. No URL to set.'}</dd>
          <dt>Token</dt>
          <dd>{config?.auth === false ? 'Not needed: REFLOWFY_API_TOKEN is not set on the API.' : config?.auth ? 'Needed. This tab holds one the API takes.' : '—'}</dd>
        </dl>
        {config?.auth && (
          <div className="field">
            <label htmlFor="api-token">Use another token</label>
            <div style={{ display: 'flex', gap: 8 }}>
              <input
                id="api-token"
                className="input mono"
                type={show ? 'text' : 'password'}
                autoComplete="off"
                value={token}
                onChange={(e) => {
                  setToken(e.target.value)
                  setCheck({ state: 'idle' })
                }}
                placeholder="Sent as Authorization: Bearer …"
              />
              <button type="button" className="btn btn-icon" aria-label={show ? 'Hide token' : 'Show token'} onClick={() => setShow((s) => !s)}>
                {show ? <EyeOff size={16} /> : <Eye size={16} />}
              </button>
            </div>
            <span className="hint">Kept in this tab only, and only once the API takes it.</span>
          </div>
        )}
        {!demo && (
          <div style={{ display: 'flex', gap: 12, alignItems: 'center' }}>
            <button className="btn" disabled={check.state === 'busy'} onClick={() => void run(() => checkApi(typed || null))}>
              {check.state === 'busy' ? 'Asking…' : 'Test connection'}
            </button>
            {'text' in check && (
              <span
                aria-live="polite"
                style={{ color: check.state === 'ok' ? 'var(--ok)' : 'var(--fail)', display: 'inline-flex', gap: 6, alignItems: 'center', fontWeight: 600, fontSize: 13 }}
              >
                {check.state === 'ok' ? <CircleCheck size={15} /> : <CircleAlert size={15} />} {check.text}
              </span>
            )}
            {config?.auth && (
              <button
                className="btn btn-primary"
                style={{ marginLeft: 'auto' }}
                disabled={!typed || check.state === 'busy'}
                onClick={() =>
                  void run(
                    () => signIn(typed),
                    () => {
                      setToken('')
                      toast('ok', 'This tab now uses the new token.')
                    },
                  )
                }
              >
                Use this token
              </button>
            )}
          </div>
        )}
      </div>
    </section>
  )
}

/** The main color of the console in this browser. */
function Appearance() {
  const [picked, setPicked] = useState(savedMainColor)

  return (
    <section className="panel" id="appearance" aria-labelledby="h-appearance">
      <div className="panel-head">
        <h2 id="h-appearance">Appearance</h2>
      </div>
      <div className="form-section">
        <div className="field">
          <fieldset className="swatches">
            <legend>Main color</legend>
            {MAIN_COLORS.map((color) => (
              <label key={color.name} className="swatch">
                <input
                  type="radio"
                  name="main-color"
                  checked={picked === color}
                  onChange={() => {
                    setPicked(color)
                    applyMainColor(color)
                    saveMainColor(color)
                  }}
                />
                <span className="swatch-dot" style={{ background: color.hex }} aria-hidden="true">
                  {picked === color && <Tick size={12} strokeWidth={3} />}
                </span>
                {color.name}
              </label>
            ))}
          </fieldset>
          <span className="hint">
            For buttons, links and the current page. This browser remembers it. The colors of run and job states stay the same.
          </span>
        </div>
      </div>
    </section>
  )
}

export function Settings() {
  const level = useStore((s) => s.level)
  const source = useStore((s) => s.source)
  const config = useStore((s) => s.config)
  const kept = useStore((s) => s.history?.retention_days)
  const kibana = useKibanaUrl()
  const demo = source === 'mock'

  return (
    <>
      <Crumbs title="Settings" items={[{ label: 'Settings' }]} />
      <div className="page-head">
        <div>
          <h1>Settings</h1>
          <p>Your session, the console’s color, and what this deployment has turned on.</p>
        </div>
      </div>

      <div className="settings">
        {/* Buttons: under the hash router a #section link is another page. */}
        <nav className="settings-nav" aria-label="Settings sections">
          {SECTIONS.map(([id, label]) => (
            <button key={id} type="button" onClick={() => document.getElementById(id)?.scrollIntoView({ block: 'start' })}>
              {label}
            </button>
          ))}
        </nav>
        <div style={{ display: 'grid', gap: 24 }}>
          <Session />
          <Appearance />

          <section className="panel" id="data" aria-labelledby="h-data">
            <div className="panel-head">
              <h2 id="h-data">Data</h2>
              <span className="meta">from GET /analytics/status</span>
            </div>
            <div className="form-section">
              <div className="field">
                <span className="label">What this deployment has on</span>
                {demo ? (
                  <>
                    <div className="segmented" role="group" aria-label="Data level">
                      {(['live', 'history', 'telemetry'] as const).map((l) => (
                        <button key={l} type="button" aria-pressed={level === l} onClick={() => setLevel(l)}>
                          {LEVEL_LABEL[l]}
                        </button>
                      ))}
                    </div>
                    <span className="hint">
                      Demo only: switch to see each screen as a deployment without ClickHouse, with history, or with telemetry too.
                    </span>
                  </>
                ) : (
                  <strong>{LEVEL_LABEL[level]}</strong>
                )}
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
                    <td>What runs now, the runs Postgres still holds, every action</td>
                  </tr>
                  <tr>
                    <td>History</td>
                    <td className="mono">analytics.enabled + clickhouse.url</td>
                    <td>Weeks of runs, the errors explorer, slowest steps, trends</td>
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
                {kept !== undefined && (
                  <>
                    <dt>Retention</dt>
                    <dd className="num">History {kept} days (ANALYTICS_RETENTION_DAYS)</dd>
                  </>
                )}
              </dl>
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
                  {demo
                    ? 'Demo: there is no API behind this page, so the data is synthetic and nothing leaves the browser'
                    : config
                      ? 'Live: every screen reads this deployment through its API'
                      : 'Connecting to the API'}
                </dd>
                <dt>API</dt>
                <dd>{demo ? 'none' : config ? `reflowfy-api ${config.version}${config.auth ? ' · token required' : ' · no token set'}` : 'not answering yet'}</dd>
                <dt>Not reported yet</dt>
                <dd>
                  Why a run was queued in the DLQ: the API keeps no note on it.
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
