import { useEffect, useState } from 'react'
import { useLocation } from 'react-router-dom'
import { CircleAlert, CircleCheck, Eye, EyeOff } from 'lucide-react'
import { ThemePicker } from '../components/ThemePicker'
import { ColorPicker } from '../components/ColorPicker'
import { Crumbs } from '../components/Crumbs'
import { useToast } from '../components/overlays'
import { checkApi, refusal, setLevel, signIn, useStore } from '../api/store'
import { LEVEL_LABEL, useKibanaUrl } from '../components/levels'
import { plural } from '../lib/format'
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '@/components/ui/card'
import { Field, FieldDescription, FieldLabel, FieldTitle } from '@/components/ui/field'
import { Input } from '@/components/ui/input'
import { Button } from '@/components/ui/button'
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table'
import { Kbd } from '@/components/ui/kbd'
import { Segmented } from '../components/controls'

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
    <Card render={<section />} id="connection" aria-labelledby="h-conn">
      <CardHeader>
        <CardTitle><h2 id="h-conn">Session</h2></CardTitle>
      </CardHeader>
      <CardContent className="grid gap-4">
        <dl className="kv">
          <dt>API</dt>
          <dd>{demo ? 'None behind this page: it shows demo data.' : 'This page is served by the API, so it talks to it on the same address. No URL to set.'}</dd>
          <dt>Token</dt>
          <dd>{config?.auth === false ? 'Not needed: REFLOWFY_API_TOKEN is not set on the API.' : config?.auth ? 'Needed. This tab holds one the API takes.' : '—'}</dd>
        </dl>
        {config?.auth && (
          <Field>
            <FieldLabel htmlFor="api-token">Use another token</FieldLabel>
            <div style={{ display: 'flex', gap: 8 }}>
              <Input
                id="api-token"
                className="mono"
                type={show ? 'text' : 'password'}
                autoComplete="off"
                value={token}
                onChange={(e) => {
                  setToken(e.target.value)
                  setCheck({ state: 'idle' })
                }}
                placeholder="Sent as Authorization: Bearer …"
              />
              <Button type="button" variant="outline" size="icon" aria-label={show ? 'Hide token' : 'Show token'} onClick={() => setShow((s) => !s)}>
                {show ? <EyeOff /> : <Eye />}
              </Button>
            </div>
            <FieldDescription>Kept in this tab only, and only once the API takes it.</FieldDescription>
          </Field>
        )}
        {!demo && (
          <div style={{ display: 'flex', gap: 12, alignItems: 'center' }}>
            <Button variant="outline" disabled={check.state === 'busy'} onClick={() => void run(() => checkApi(typed || null))}>
              {check.state === 'busy' ? 'Asking…' : 'Test connection'}
            </Button>
            {'text' in check && (
              <span
                aria-live="polite"
                style={{ color: check.state === 'ok' ? 'var(--ok)' : 'var(--fail)', display: 'inline-flex', gap: 6, alignItems: 'center', fontWeight: 600, fontSize: 13 }}
              >
                {check.state === 'ok' ? <CircleCheck size={15} /> : <CircleAlert size={15} />} {check.text}
              </span>
            )}
            {config?.auth && (
              <Button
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
              </Button>
            )}
          </div>
        )}
      </CardContent>
    </Card>
  )
}

const bringUp = (id: string) => document.getElementById(id)?.scrollIntoView({ block: 'start' })

export function Settings() {
  // `/settings#data`: the browser does not follow it, since the hash holds the whole address.
  const location = useLocation()
  useEffect(() => {
    if (location.hash) bringUp(location.hash.slice(1))
  }, [location])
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
          <p>Your session, how the console looks, and what this deployment has turned on.</p>
        </div>
      </div>

      <div className="settings">
        {/* Buttons: under the hash router a #section link is another page. */}
        <nav className="sticky top-20 grid gap-0.5" aria-label="Settings sections">
          {SECTIONS.map(([id, label]) => (
            <Button key={id} variant="ghost" className="justify-start text-muted-foreground" onClick={() => bringUp(id)}>
              {label}
            </Button>
          ))}
        </nav>
        <div style={{ display: 'grid', gap: 24 }}>
          <Session />

          <Card render={<section />} id="appearance" aria-labelledby="h-appearance">
            <CardHeader>
              <CardTitle><h2 id="h-appearance">Appearance</h2></CardTitle>
            </CardHeader>
            <CardContent className="grid gap-4">
              <ThemePicker />
              <ColorPicker />
            </CardContent>
          </Card>

          <Card render={<section />} id="data" aria-labelledby="h-data">
            <CardHeader>
              <CardTitle><h2 id="h-data">Data</h2></CardTitle>
              <CardDescription>from GET /analytics/status</CardDescription>
            </CardHeader>
            <CardContent className="grid gap-4">
              <Field>
                <FieldTitle>What this deployment has on</FieldTitle>
                {demo ? (
                  <>
                    <Segmented
                      className="w-fit!"
                      aria-label="Data level"
                      value={level}
                      choices={(['live', 'history', 'telemetry'] as const).map((l) => ({ value: l, label: LEVEL_LABEL[l] }))}
                      onChange={setLevel}
                    />
                    <FieldDescription>
                      Demo only: switch to see each screen as a deployment without ClickHouse, with history, or with telemetry too.
                    </FieldDescription>
                  </>
                ) : (
                  <strong>{LEVEL_LABEL[level]}</strong>
                )}
              </Field>
              <Table>
                <TableHeader>
                  <TableRow>
                    <TableHead scope="col">Level</TableHead>
                    <TableHead scope="col">Turned on with</TableHead>
                    <TableHead scope="col">Adds</TableHead>
                  </TableRow>
                </TableHeader>
                <TableBody>
                  <TableRow>
                    <TableCell>Live only</TableCell>
                    <TableCell className="mono">nothing extra</TableCell>
                    <TableCell>What runs now, the runs Postgres still holds, every action</TableCell>
                  </TableRow>
                  <TableRow>
                    <TableCell>History</TableCell>
                    <TableCell className="mono">analytics.enabled + clickhouse.url</TableCell>
                    <TableCell>Weeks of runs, the errors explorer, slowest steps, trends</TableCell>
                  </TableRow>
                  <TableRow>
                    <TableCell>Telemetry</TableCell>
                    <TableCell className="mono">telemetry.enabled</TableCell>
                    <TableCell>Job traces, CPU and memory of each process, log lines dropped</TableCell>
                  </TableRow>
                </TableBody>
              </Table>
              <dl className="kv">
                <dt>Logs</dt>
                <dd>
                  {kibana ? (
                    <>
                      Kibana at <span className="mono">{kibana}</span> (KIBANA_URL on the API)
                    </>
                  ) : (
                    'KIBANA_URL is not set on the API, so “View logs” has nowhere to open.'
                  )}
                </dd>
                {kept !== undefined && (
                  <>
                    <dt>Retention</dt>
                    <dd className="num">History {plural(kept, 'day')} (ANALYTICS_RETENTION_DAYS)</dd>
                  </>
                )}
              </dl>
            </CardContent>
          </Card>

          <Card render={<section />} id="about" aria-labelledby="h-about">
            <CardHeader>
              <CardTitle><h2 id="h-about">About this console</h2></CardTitle>
            </CardHeader>
            <CardContent>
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
                <dt>Shortcuts</dt>
                <dd>
                  <Kbd>Ctrl K</Kbd> or <Kbd>/</Kbd> search · <Kbd>Esc</Kbd> closes dialogs and drawers
                </dd>
              </dl>
            </CardContent>
          </Card>
        </div>
      </div>
    </>
  )
}
