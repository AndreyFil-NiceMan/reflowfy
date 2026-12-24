import { useState, type FormEvent } from 'react'
import { Link, useNavigate, useParams, useSearchParams } from 'react-router-dom'
import { CalendarClock, CircleAlert, Play } from 'lucide-react'
import { failure, runFound, runPipeline, scheduleDlq, useStore, useWatchExecution } from '../api/store'
import { url } from '../api/client'
import { foundBody, runRequest, scheduleBody } from '../api/live'
import type { ExecutionMode, RunOptions } from '../api/types'
import { Crumbs } from '../components/Crumbs'
import { Empty, Plate } from '../components/bits'
import { useToast } from '../components/overlays'
import { LimitFields, ParamFields, ReasonField, WhenField } from '../components/RunFields'
import { stringify } from '../lib/exactJson'
import { num } from '../lib/format'
import { limitText } from '../lib/limits'
import { useRunForm } from '../lib/runForm'
import { Checkbox } from '@/components/ui/checkbox'
import { Label } from '@/components/ui/label'
import { Button, buttonVariants } from '@/components/ui/button'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { Field, FieldDescription, FieldTitle } from '@/components/ui/field'
import { Alert, AlertDescription } from '@/components/ui/alert'
import { Segmented } from '../components/controls'

/** What `Queue run` sends. */
function dlqRequest(pipeline: string, params: Record<string, unknown>, when: string, options: RunOptions) {
  const at = Date.parse(when)
  return { route: '/dlq/schedule', query: undefined, body: scheduleBody(pipeline, params, Number.isNaN(at) ? new Date() : new Date(at), options) }
}

const INLINE_BODY = 2000
/** The request as a shell line that can be pasted. A long body goes in a file of its own. */
function curlOf(r: { route: string; query?: Record<string, string | number | null>; body?: unknown }, token: boolean): { command: string; file: number | null } {
  const quote = (s: string) => `'${s.replace(/'/g, `'\\''`)}'`
  const lines = [`curl -X POST "$REFLOWFY_URL"${quote(url(r.route, r.query))}`]
  if (token) lines.push('-H "Authorization: Bearer $REFLOWFY_API_TOKEN"')
  let file: number | null = null
  if (r.body !== undefined) {
    const text = stringify(r.body, 2)
    lines.push('-H "Content-Type: application/json"')
    if (text.length > INLINE_BODY) file = text.length
    lines.push(`-d ${file ? '@body.json' : quote(text)}`)
  }
  return { command: lines.join(' \\\n  '), file }
}

/** The limit the run gets: the one typed here, else the pipeline's own. */
const limitSaid = (typed: number | null, own: number | null, unit: 'jobs' | 'records') =>
  typed === null ? `${limitText(own, unit)}${own ? ' (pipeline)' : ''}` : `${limitText(typed, unit)} (this run)`

export function RunPipeline() {
  const { name = '' } = useParams()
  // Another pipeline is another form: nothing typed for one is sent to the next.
  return <RunPipelineForm key={name} name={name} />
}

function RunPipelineForm({ name }: { name: string }) {
  const [search] = useSearchParams()
  const p = useStore((s) => s.pipelines.find((x) => x.name === name))
  const from = useStore((s) => s.executions.find((e) => e.execution_id === search.get('from')))
  // Live, a listed run has no params until its /stats is read.
  const fromRead = useWatchExecution(search.get('from') ?? '')
  const waiting = from !== undefined && !from.stats_read && fromRead !== 'missing'
  const navigate = useNavigate()
  const toast = useToast()

  const [later, setLater] = useState(false)
  // Its parameters only: the limits and the reason are chosen for each run.
  const form = useRunForm(p, from && { params: from.runtime_params, rate_limit: null, record_rate_limit: null, reason: null }, later)
  const [mode, setMode] = useState<ExecutionMode | null>(null)
  const deployed = useStore((st) => st.health?.mode)
  const token = useStore((st) => st.config?.auth !== false)
  const [busy, setBusy] = useState(false)

  if (!p) {
    return (
      <>
        <Crumbs title="Pipeline not found" items={[{ label: 'Pipelines', to: '/pipelines' }, { label: name }]} />
        <Empty title={`No pipeline named ${name}`} action={<Link className={buttonVariants({ variant: 'outline' })} to="/pipelines">All pipelines</Link>} />
      </>
    )
  }

  const { errors, params, options, parsed, when, found } = form
  const pushed = found?.records ?? parsed?.length ?? null
  const jobsEstimate = pushed === null ? null : Math.ceil(pushed / (p.records_per_job ?? 100))

  const curl = curlOf(
    later
      ? dlqRequest(p.name, params, when, options)
      : found
        ? { route: '/archaeologist/run', body: foundBody(p.name, found, params, mode, options) }
        : { route: p.run_path, ...runRequest(p, params, mode, options) },
    token,
  )

  const submit = (ev: FormEvent) => {
    ev.preventDefault()
    if (waiting) return
    if (!form.check()) return
    setBusy(true)
    void (async () => {
      try {
        if (later) {
          const warnings = await scheduleDlq(p.name, params, new Date(when).toISOString(), options)
          toast(warnings.length > 0 ? 'fail' : 'ok', <>Queued in the DLQ for {new Date(when).toLocaleString('en-GB')}. {warnings.join(' ')} <Link to="/dlq">Open DLQ</Link></>)
          navigate('/dlq')
        } else {
          const id = found ? await runFound(p.name, found, params, { mode, ...options }) : await runPipeline(p.name, params, { mode, ...options })
          toast('ok', `${p.name} accepted (202). Planning has started.`)
          navigate(`/executions/${id}`)
        }
      } catch (e) {
        toast('fail', failure(e))
        setBusy(false)
      }
    })()
  }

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
        <Card className="gap-0 py-0">
          <div className="form-section">
            <Plate p={p} />
          </div>
          <div className="form-section" data-guide="parameters">
            <h2>Parameters</h2>
            <ParamFields p={p} form={form} />
          </div>

          <div className="form-section" data-guide="run-options">
            <h2>Execution</h2>
            <Label>
              <Checkbox checked={later} onCheckedChange={setLater} />
              Run later instead: queue it in the DLQ
            </Label>
            {later ? (
              <WhenField form={form} />
            ) : (
              <Field>
                <FieldTitle id="mode-label">Mode</FieldTitle>
                <Segmented
                  className="w-fit!"
                  aria-labelledby="mode-label"
                  value={mode ?? 'default'}
                  onChange={(m) => setMode(m === 'default' ? null : m)}
                  choices={[
                    { value: 'default', label: 'Default' },
                    { value: 'distributed', label: 'Distributed' },
                    { value: 'local', label: 'Local' },
                  ]}
                />
                <FieldDescription>{mode === null ? `What this deployment is set to${deployed ? `: ${deployed}` : ' (EXECUTION_MODE)'}.` : mode === 'distributed' ? 'Jobs go to Kafka and the worker pool.' : 'Jobs run in the manager’s process. For small runs and debugging.'}</FieldDescription>
              </Field>
            )}
            <LimitFields p={p} form={form} />
            <ReasonField form={form} />
          </div>
        </Card>

        <Card className="summary" render={<aside />} aria-labelledby="h-summary" data-guide="request">
          <CardHeader>
            <CardTitle><h2 id="h-summary">Request</h2></CardTitle>
          </CardHeader>
          <CardContent style={{ display: 'grid', gap: 16 }}>
            <dl className="kv">
              <dt>Route</dt>
              <dd className="mono" style={{ fontSize: 12 }}>
                {later ? 'POST /dlq/schedule' : `POST ${found ? '/archaeologist/run' : p.run_path}`}
              </dd>
              <dt>Mode</dt>
              <dd>{(later ? null : mode) ?? `deployment default${deployed ? ` (${deployed})` : ''}`}</dd>
              <dt>Job rate limit</dt>
              <dd className="num">{limitSaid(options.rate_limit, p.rate_limit, 'jobs')}</dd>
              <dt>Record rate limit</dt>
              <dd className="num">{limitSaid(options.record_rate_limit, p.record_rate_limit, 'records')}</dd>
              {options.reason && (
                <>
                  <dt>Reason</dt>
                  <dd>{options.reason}</dd>
                </>
              )}
              {jobsEstimate !== null && (
                <>
                  <dt>Jobs</dt>
                  <dd className="num">
                    {num(jobsEstimate)} ({num(pushed!)} records ÷ {p.records_per_job})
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
            {form.touched && errors.length > 0 && (
              <Alert variant="destructive" role="alert">
                <CircleAlert size={16} />
                <AlertDescription>
                  Fix {errors.length === 1 ? 'this field' : `these ${errors.length} fields`} first: {errors.map((e) => e.label).join(', ')}.
                </AlertDescription>
              </Alert>
            )}
            <Button type="submit" style={{ height: 40 }} disabled={busy || waiting}>
              {later ? <CalendarClock /> : <Play />}
              {busy ? 'Sending…' : waiting ? 'Reading that run’s parameters…' : later ? 'Queue run' : `Start ${p.name}`}
            </Button>
          </CardContent>
        </Card>
      </form>
    </>
  )
}
