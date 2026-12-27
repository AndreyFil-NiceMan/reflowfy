// Starts a run in a panel over the page it was asked for on, one step at a time: what it runs
// with, when and how, and a last look. The page stays; a message links to the run.
import { useEffect, useRef, useState, type FormEvent, type ReactNode, type RefObject } from 'react'
import { flushSync } from 'react-dom'
import { Link } from 'react-router-dom'
import { CalendarClock, Check, ChevronDown, CircleAlert, CircleCheck, Pencil, Play } from 'lucide-react'
import { ActionError, failure, runFound, runPipeline, scheduleDlq, useStore, useWatchExecution } from '../api/store'
import type { Execution, ExecutionMode, Pipeline } from '../api/types'
import { useLeaving } from '../lib/addressParams'
import { stringify } from '../lib/exactJson'
import { num, shortId } from '../lib/format'
import { limitText } from '../lib/limits'
import { noRoute } from '../lib/pipelines'
import { useRunForm } from '../lib/runForm'
import { curlOf, requestOf } from '../lib/runRequest'
import { CopyText, Empty } from './bits'
import { Segmented } from './controls'
import { Drawer, useToast, useUnsaved } from './overlays'
import { RunLink } from './RunLink'
import { ExtraParams, LimitFields, ParamFields, ReasonField, useRecordSearch, WhenField } from './RunFields'
import { Alert, AlertDescription } from '@/components/ui/alert'
import { Button } from '@/components/ui/button'
import { Collapsible, CollapsibleContent, CollapsibleTrigger } from '@/components/ui/collapsible'
import { Field, FieldDescription, FieldTitle } from '@/components/ui/field'

interface Props {
  /** The pipeline to run; undefined: closed. */
  name: string | undefined
  /** An earlier execution, whose parameters fill the form. */
  from?: string
  onClose: () => void
}

export function RunDrawer({ name, from, onClose }: Props) {
  const p = useStore((s) => s.pipelines.find((x) => x.name === name))
  const prior = useStore((s) => s.executions.find((e) => e.execution_id === from))
  // Live, a listed run has no params until its /stats is read.
  const read = useWatchExecution(from ?? '')
  const reading: Reading = !from || prior?.stats_read ? 'read' : read === 'missing' ? 'missing' : read === 'unread' ? 'failed' : 'loading'
  // Which opening of the panel this is. An answer that comes after it was closed must not close
  // whatever the reader has open by then.
  const opening = useRef<object | null>(null)
  useEffect(() => {
    opening.current = name === undefined ? null : {}
    return () => {
      opening.current = null
    }
  }, [name, from])
  return (
    <Drawer
      open={name !== undefined}
      onClose={onClose}
      title={`Run ${name}`}
      sub={
        <>
          {p?.description} {from && reading === 'read' && <>Filled in from execution <span className="mono">{shortId(from)}</span>.</>}
        </>
      }
    >
      {/* Another pipeline is another form: nothing typed for one is sent to the next. */}
      {!p ? (
        <Empty title={`No pipeline named ${name}`} />
      ) : p.run_path === null ? (
        <Empty title="No run route">{noRoute(p.name)}</Empty>
      ) : (
        <RunSteps key={p.name} p={p} from={from} prior={prior} reading={reading} opening={opening} onClose={onClose} />
      )}
    </Drawer>
  )
}

/** Whether the parameters of the earlier run are here. */
type Reading = 'read' | 'loading' | 'missing' | 'failed'

interface Step {
  /** Also the name the guide points at it by. */
  id: 'parameters' | 'run-options' | 'request'
  name: string
  /** What was chosen in it, once it is done. */
  said: string
  body: ReactNode
}

/** The step a field is in, by its id: every other field is one of the parameters. */
const stepOf = (field: string): Step['id'] =>
  field === 'reason' ? 'request' : ['when', 'rate', 'record-rate', 'extra-params'].includes(field) ? 'run-options' : 'parameters'

/** A limit as the closed step says it: the one asked for, else the pipeline's own. */
function limitSaid(asked: number | null | undefined, own: number | null, computed: boolean, unit: 'jobs' | 'records'): string[] {
  if ((asked ?? null) === null && computed) return [`${unit === 'jobs' ? 'job' : 'record'} rate limit decided by the pipeline`]
  const limit = asked ?? own
  return limit ? [limitText(limit, unit)] : []
}

const records = (n: number) => `${num(n)} ${n === 1 ? 'record' : 'records'}`

interface StepsProps {
  p: Pipeline
  from?: string
  prior?: Execution
  reading: Reading
  opening: RefObject<object | null>
  onClose: () => void
}

function RunSteps({ p, from, prior, reading, opening, onClose }: StepsProps) {
  const toast = useToast()
  const asks = p.kind === 'push' || p.parameters.length > 0
  const [now, setNow] = useState<Step['id']>(asks ? 'parameters' : 'request')
  const [later, setLater] = useState(false)
  const [mode, setMode] = useState<ExecutionMode | null>(null)
  const [busy, setBusy] = useState(false)
  const [refused, setRefused] = useState('')
  const list = useRef<HTMLOListElement>(null)
  const deployed = useStore((s) => s.health?.mode)
  const token = useStore((s) => s.config?.auth !== false)
  const waiting = reading === 'loading' || reading === 'failed'
  // Its parameters only: the limits and the reason are chosen for each run.
  const form = useRunForm(p, prior && { params: prior.runtime_params, rate_limit: null, record_rate_limit: null, reason: null }, later)
  const { params, options, found } = form
  useUnsaved(form.typed && !busy)
  // The search a run was refused for.
  const [gone, setGone] = useState<string | null>(null)
  // Other records: what the last try was refused for is over.
  const setFound: typeof form.setFound = (v) => {
    setRefused('')
    form.setFound(v)
  }
  const search = useRecordSearch(p, { ...form, setFound }, gone)

  /** Opens a step, at the field that is wrong or else its first one. */
  const show = (step: Step['id'], field?: string) => {
    flushSync(() => setNow(step))
    const first = list.current?.querySelector<HTMLElement>('.arch-form :is(input, textarea, button)')
    ;((field && document.getElementById(field)) || first)?.focus()
  }

  // What the server refused is about the form as it was sent, so any change clears it.
  const change = (step: Step['id']) => {
    setRefused('')
    show(step)
  }

  // The reader has left the form also when they are on the way to another page. Closing it would go to
  // another address than theirs, and what it says of a refusal goes with it.
  const leaving = useLeaving()
  const send = async () => {
    const here = opening.current
    const left = () => opening.current !== here || leaving()
    setBusy(true)
    try {
      if (later) {
        const at = new Date(form.when)
        const warnings = await scheduleDlq(p.name, params, at.toISOString(), options)
        toast(warnings.length > 0 ? 'fail' : 'ok', <>{p.name} queued in the DLQ for {at.toLocaleString('en-GB')}. {warnings.join(' ')} <Link to="/dlq">Open DLQ</Link></>)
      } else {
        const id = found ? await runFound(p.name, found, params, { mode, ...options }) : await runPipeline(p.name, params, { mode, ...options })
        toast('ok', <>{p.name} started. <RunLink id={id}>Open the run</RunLink></>)
      }
      if (!left()) onClose()
      // Still up until the next page is there: it takes no second press.
      else if (opening.current === here) return
    } catch (e) {
      setRefused(failure(e))
      if (left()) toast('fail', `${p.name} was not ${later ? 'queued' : 'started'}: ${failure(e)}`)
      else if (found && e instanceof ActionError && e.status === 409) setGone(found.pit_id)
    }
    setBusy(false)
  }

  const order: Step['id'][] = [...(asks ? ['parameters' as const] : []), 'run-options', 'request']
  const at = order.indexOf(now)
  /** On to the next step, or to `send`. What an earlier step still needs comes first. */
  const go = (to: Step['id'] | 'send') => {
    setRefused('')
    form.check()
    const wrong = form.errors.find((e) => to === 'send' || order.indexOf(stepOf(e.id)) < order.indexOf(to))
    if (wrong) show(stepOf(wrong.id), wrong.id)
    else if (to === 'send') void send()
    else show(to)
  }
  const submit = (ev: FormEvent) => {
    ev.preventDefault()
    if (now === 'request') {
      if (!waiting) go('send')
    } else go(order[at + 1])
  }

  const pushed = found?.records ?? form.parsed?.length ?? null
  const perJob = p.records_per_job ?? 100
  const jobs = pushed === null ? 0 : Math.ceil(pushed / perJob)
  const start = later ? new Date(form.when).toLocaleString('en-GB', { dateStyle: 'medium', timeStyle: 'short' }) : 'Now'
  const given = Object.entries(params).filter(([k]) => k !== 'records').map(([k, v]) => `${k}=${typeof v === 'object' || String(v).trim() === '' ? stringify(v) : String(v)}`)
  const limits = [
    ...limitSaid(options.rate_limit, p.rate_limit, p.computes_rate_limit, 'jobs'),
    ...limitSaid(options.record_rate_limit, p.record_rate_limit, p.computes_record_rate_limit, 'records'),
  ]
  const curl = curlOf(requestOf(p, form, mode), token)

  const steps: Step[] = [
    {
      id: 'parameters',
      name: p.kind === 'push' ? 'Records and parameters' : 'Parameters',
      said: [...(pushed === null ? [] : [records(pushed)]), ...given].join(' · ') || 'Defaults',
      body: (
        <>
          <ParamFields p={p} form={form} search={search.box} />
          <Button type="submit">Next: when and how</Button>
        </>
      ),
    },
    {
      id: 'run-options',
      name: 'When and how',
      said: [start, `${(later ? null : mode) ?? 'default'} mode`, ...(limits.length > 0 ? limits : ['no rate limit'])].join(' · '),
      body: (
        <>
          <Field>
            <FieldTitle id="start-label">Start</FieldTitle>
            {found ? (
              <p>Now. Records from Archaeologist are kept for {found.minutes} minutes, so they cannot wait. To run later, paste the records.</p>
            ) : (
              <Segmented className="w-fit!" aria-labelledby="start-label" value={later ? 'later' : 'now'} onChange={(v) => setLater(v === 'later')} choices={[{ value: 'now', label: 'Now' }, { value: 'later', label: 'Later' }]} />
            )}
            {later && <FieldDescription>It waits in the DLQ until then.</FieldDescription>}
          </Field>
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
          <ExtraParams p={p} form={form} />
          <Button type="submit">Next: check and start</Button>
        </>
      ),
    },
    {
      id: 'request',
      name: 'Check and start',
      said: '',
      body: (
        <>
          <div className="arch-count">
            <CircleCheck size={20} aria-hidden="true" />
            <div>
              <strong>Ready to {later ? 'queue' : 'start'}</strong>
              <p>
                {!asks && 'This pipeline takes no parameters. '}
                {pushed !== null && `${records(pushed)} in ${num(jobs)} ${jobs === 1 ? 'job' : 'jobs'}. `}
                {p.enable_duplicate_records === false && `Records already sent${p.dedup_key ? ` by ${p.dedup_key}` : ''} are dropped. `}
                {later ? `It starts ${start}.` : 'It starts right away, and you stay on this page.'}
              </p>
            </div>
          </div>
          <ReasonField form={form} />
          <Collapsible>
            <CollapsibleTrigger render={<Button type="button" variant="ghost" size="sm" className="group -ml-2" />}>
              <ChevronDown className="transition-transform group-aria-expanded:rotate-180" /> Show request
            </CollapsibleTrigger>
            <CollapsibleContent>
              <pre className="code code-wrap mt-2" aria-label="The same request with curl">
                {curl.command}
              </pre>
              {curl.file && (
                <>
                  <p className="dim mt-2" style={{ fontSize: 12 }}>
                    <span className="mono">body.json</span> is the {num(curl.file.text.length)}-character body, in short:{' '}
                    <CopyText text={curl.file.text} name="body.json">
                      <span className="underline">Copy all of it</span>
                    </CopyText>
                  </p>
                  <pre className="code code-wrap mt-2" aria-label="body.json in short">
                    {curl.file.brief}
                  </pre>
                </>
              )}
            </CollapsibleContent>
          </Collapsible>
          <Button type="submit" disabled={busy || waiting}>
            {later ? <CalendarClock /> : <Play />}
            {busy ? 'Sending…' : waiting ? (reading === 'failed' ? 'That run could not be read' : 'Reading that run’s parameters…') : later ? 'Queue run' : `Start ${p.name}`}
          </Button>
        </>
      ),
    },
  ]

  return (
    <>
      {/* A run without parameters has no step for them: the guide points at the whole form instead. */}
      <form onSubmit={submit} onChange={() => setRefused('')} noValidate data-guide={asks ? undefined : 'parameters'}>
        {from && reading !== 'read' && (
          <Alert className="mb-4" variant={reading === 'loading' ? undefined : 'warning'} role="status">
            <CircleAlert size={16} />
            <AlertDescription>
              {reading === 'loading' && <>Reading the parameters of execution {shortId(from)}…</>}
              {reading === 'failed' && <>Execution {shortId(from)} could not be read, so its parameters are not filled in yet. Trying again…</>}
              {reading === 'missing' && <>Execution {shortId(from)} is not there any more, so nothing is filled in from it.</>}
            </AlertDescription>
          </Alert>
        )}
        <ol className="arch-steps" ref={list}>
          {steps
            .filter((s) => order.includes(s.id))
            .map((s, i) => {
              const state = i < at ? 'done' : i === at ? 'now' : 'next'
              return (
                <li key={s.id} data-guide={s.id} data-state={state} aria-current={state === 'now' ? 'step' : undefined}>
                  <span className="arch-dot" aria-hidden="true">
                    {state === 'done' ? <Check size={14} /> : i + 1}
                  </span>
                  <div className="arch-step">
                    <div className="arch-step-head">
                      <h3>{s.name}</h3>
                      {state === 'done' && (
                        <Button type="button" variant="outline" size="sm" aria-label={`Change: ${s.name}`} disabled={busy} onClick={() => change(s.id)}>
                          <Pencil /> Change
                        </Button>
                      )}
                    </div>
                    {state === 'done' && <p className="mono arch-said">{s.said}</p>}
                    {state === 'now' && (
                      <div className="arch-form">
                        {s.body}
                        {refused && (
                          <Alert variant="destructive" role="alert">
                            <CircleAlert size={16} />
                            <AlertDescription>{refused}</AlertDescription>
                          </Alert>
                        )}
                      </div>
                    )}
                  </div>
                </li>
              )
            })}
        </ol>
      </form>
      {search.panel}
    </>
  )
}
