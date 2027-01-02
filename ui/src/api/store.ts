// The console's one store. Against a deployment (`GET /config` answers) it follows the API's
// live updates (GET /events), polls it for the rest and whenever they are not to be had, and
// every action calls the real route; without one the demo (demo.ts) takes its place.
import { useEffect, useMemo, useRef, useState } from 'react'
import { ApiError, TOKEN_KEY, UNKNOWN_OUTCOME, api, dropToken, isConfig, isSignedOut, serverNow, type ApiConfig } from './client'
import { followEvents, type LiveEvent } from './events'
import { countsQuery, executionQuery, historyCountsQuery, historyExecutionQuery, inOrderOf, MOVING, type ExecutionFilters } from './executionQuery'
import { byStateOnly, jobCountsQuery, jobsQuery, type JobFilters } from './jobQuery'
import * as live from './live'
import type * as A from './schema'
import { demo, loadDemo, stopDemo, type Demo } from './standIn'
import { schedulesOf } from '../lib/pipelines'
import { isOpen } from '../lib/states'
import { ActionError, commit, state, useStore, type Actions, type DataLevel, type State } from './state'
import { JOB_STATES, type ArchivedDlqJob, type ErrorGroup, type Execution, type HealthComponent, type SystemHealth } from './types'

export { ActionError, useStore, type DataLevel, type State } from './state'

export const failedRecordsOf: Demo['failedRecordsOf'] = (e) => demo().failedRecordsOf(e)
export const mockFindJob: Demo['mockFindJob'] = (e, jobId) => demo().mockFindJob(e, jobId)

/** A retry refused because the history does not hold the failures yet: the one refusal that offers
 * `force=true` (`_check_history_synced` in the manager). */
export function historyBehind(err: unknown): boolean {
  return err instanceof ActionError && err.status === 409 && /\bforce=true\b/.test(err.message)
}

/** What a toast says when an action failed. */
export function failure(err: unknown): string {
  return err instanceof ActionError ? err.message : UNKNOWN_OUTCOME
}

// ---- Deployment level (GET /analytics/status) ------------------------------------------------

export function setLevel(level: DataLevel) {
  commit({ level })
}

/** For tests: as if the history had been copied just now. */
export function markSynced() {
  commit({ synced_at: Date.now() })
}

// ---- Live: the API --------------------------------------------------------------------------

const isLive = () => state().source === 'live'
const message = (err: unknown) => (err instanceof Error ? err.message : 'The API did not answer.')

/** Run a route; a refusal (404/409/422…) becomes the ActionError the screens show. */
async function call<T>(fn: () => Promise<T>): Promise<T> {
  try {
    return await fn()
  } catch (err) {
    const status = err instanceof ApiError ? err.status : 0
    throw new ActionError(status ? `${message(err)} (${status})` : message(err), status)
  }
}

/** Execution ids a schedule or the DLQ started, so the list can say how a run began. */
let startedBy = { schedule: new Set<string>(), dlq: new Set<string>() }

/** Why each read last failed: the runs' next answer does not mean the catalog came too. */
const failed: { executions: string | null; catalog: string | null } = { executions: null, catalog: null }
const pollError = () => failed.executions ?? failed.catalog
/** Which of the lists have been read at all. */
const haveRead = { executions: false, catalog: false }

/** While the stream goes on, what its events tell and what only another API changes is read this seldom. */
const RARELY_MS = 5 * 60_000
/** When the list of runs last came. */
let listedAt = 0

/** A request with no answer after this long is taken for lost (a laptop that slept). */
const LOST_MS = 30_000

/** A read that is asked again and again. `ask` resolves to what puts its answer on the screen. An
 * answer that comes after that of a later request is older than what is shown, and is dropped. A
 * `poll` waits for the request under way instead of adding another. */
function inOrder(ask: () => Promise<() => void>, failed: (err: unknown) => void = () => undefined) {
  let last = 0
  let answered = 0
  let at = 0
  return async (poll = false) => {
    if (poll && last > answered && Date.now() - at < LOST_MS) return
    const mine = ++last
    at = Date.now()
    const put = (show: () => void) => {
      if (mine < answered) return
      answered = mine
      show()
    }
    try {
      put(await ask())
    } catch (err) {
      put(() => failed(err))
    }
  }
}

const notRead = (name: keyof typeof failed) => (err: unknown) => void (failed[name] = message(err))

const pollExecutions = inOrder(async () => {
  const asked = ++clock
  const rows = await live.read.executions()
  return () => putExecutions(rows, asked)
}, notRead('executions'))

function putExecutions(rows: A.ExecutionRow[], asked: number) {
  const prev = new Map(state().executions.map((e) => [e.execution_id, e]))
  const listed = rows.map((r) => {
    const known = prev.get(r.execution_id)
    return known && newerThan(r.execution_id, asked) ? known : putRow(r, known, asked)
  })
  const ids = new Set(listed.map((e) => e.execution_id))
  // Not in the answer is not gone: it holds the newest ones, as they were when it was asked for.
  // What stays beside them is what something still keeps current, or it would never change again.
  const beside = state().executions.filter(
    (e) =>
      !ids.has(e.execution_id) &&
      (e.execution_id === onScreen || newerThan(e.execution_id, asked) || (followed.has(e.execution_id) && isOpen(e.state))),
  )
  const fired = scheduleFired(rows)
  failed.executions = null
  haveRead.executions = true
  listedAt = Date.now()
  commit({ executions: beside.length ? [...listed, ...beside].sort(newestFirst) : listed, poll_error: pollError() })
  if (fired) void pollCatalog()
}

// ---- Live updates: GET /events -----------------------------------------------------------------

/** How many events have come: whether anything changed since a list was read. */
let pushes = 0
/** Counts the events and the questions about runs, in the order they came and were asked. */
let clock = 0
/** What each execution is shown by: its last row and its last `/stats`, each with the `clock` it was
 * told or asked for at. An answer asked for before the one shown is older, and must not undo it. */
const shownBy = new Map<string, { row: A.ExecutionSummary | null; rowAt: number; statsAt: number }>()
const shownOf = (id: string) => shownBy.get(id) ?? { row: null, rowAt: 0, statsAt: 0 }
function newerThan(id: string, asked: number): boolean {
  const { rowAt, statsAt } = shownOf(id)
  return Math.max(rowAt, statsAt) > asked
}
const ofRow = (row: A.ExecutionSummary, prev: Execution | undefined) =>
  live.toExecution(row, prev, startedBy.schedule, startedBy.dlq, row.execution_id === onScreen)

/** The run as `row` has it, of what was told or asked for at `at`. */
function putRow(row: A.ExecutionSummary, prev: Execution | undefined, at: number): Execution {
  shownBy.set(row.execution_id, { ...shownOf(row.execution_id), row, rowAt: at })
  return ofRow(row, prev)
}

/** The executions the open stream has told of. Its first event is every one it follows, so an open
 * run it never named has ended while there was no stream. */
const followed = new Set<string>()
/** The last rows the open stream told, for the stream that takes its place to go on from; and
 * whether this one was asked to, and has not said yet if it does. */
let toldTo: string | null = null
let resuming = false

export const newestFirst = (a: Execution, b: Execution) => Date.parse(b.created_at) - Date.parse(a.created_at) || b.execution_id.localeCompare(a.execution_id)

function onEvent(event: LiveEvent) {
  // Asked to go on, it began again: what the stream before it told of may have ended since.
  if (resuming && event.name !== 'resumed') {
    followed.clear()
    returned()
  }
  resuming = false
  if (event.name === 'resumed') return
  pushes += 1
  const at = ++clock
  if (event.name === 'execution') return applyStats(event.data, at)
  toldTo = event.id ?? null
  const fired = scheduleFired(event.data)
  const all = new Map(state().executions.map((e) => [e.execution_id, e]))
  for (const row of event.data) {
    followed.add(row.execution_id)
    all.set(row.execution_id, putRow(row, all.get(row.execution_id), at))
  }
  failed.executions = null
  commit({ executions: [...all.values()].sort(newestFirst), poll_error: pollError() })
  if (fired) void pollCatalog()
}

/** An execution's `/stats` of `at`, onto its row (or as a row of its own: a run older than the list).
 * Only it has the jobs in flight and the child runs, so one older than the row still counts: under it. */
function applyStats(s: A.ExecutionStats, at: number) {
  const id = s.execution_id
  const shown = shownOf(id)
  if (shown.statsAt > at) return
  shownBy.set(id, { ...shown, statsAt: at })
  const current = state().executions.find((e) => e.execution_id === id)
  const told = live.withStats(current ?? live.toExecution(s, undefined, startedBy.schedule, startedBy.dlq), s)
  const next = shown.row && shown.rowAt > at ? ofRow(shown.row, told) : told
  commit({ executions: current ? state().executions.map((e) => (e.execution_id === id ? next : e)) : [...state().executions, next] })
}

/** The execution on the screen, whose stats the stream sends too. */
let onScreen: string | null = null
let stream: AbortController | null = null
let reopen: number | undefined
let failures = 0
/** The stream has broken off since it last told something. */
let lost = false
/** The API has no `/events` (a 404: an older one) or wants a sign-in: asked again only after one. */
let refused = false

/** Open the stream, in place of the one there is. One per tab, and none for a hidden tab: a
 * browser opens six connections to a server at most, and every request needs one. */
function openStream() {
  window.clearTimeout(reopen)
  // In place of an open one it goes on where that one was: every row again is 170 KB for each run
  // opened or closed. After a time without a stream it starts afresh.
  if (!stream || document.hidden) toldTo = null
  resuming = toldTo !== null
  stream?.abort()
  stream = null
  if (!resuming) followed.clear()
  if (!isLive() || isSignedOut() || document.hidden || refused) return commit({ pushed: false })
  const mine = new AbortController()
  stream = mine
  // From the first event on, not from the opening: a manager that cannot read its database opens
  // the stream and then ends it.
  const told = (event: LiveEvent) => {
    if (stream !== mine) return
    failures = 0
    if (!state().pushed) {
      commit({ pushed: true })
      if (lost) returned()
      lost = false
    }
    onEvent(event)
  }
  const ended = (err?: unknown) => {
    if (stream !== mine) return
    stream = null
    lost = true
    followed.clear()
    commit({ pushed: false })
    refused = err instanceof ApiError && (err.status === 404 || err.status === 401)
    if (refused) return
    // Polling goes on meanwhile. Longer each time, so a manager that is down is not hammered.
    reopen = window.setTimeout(openStream, Math.min(30_000, 1000 * 2 ** failures))
    failures += 1
  }
  followEvents(onScreen, toldTo, told, mine.signal).then(() => ended(), ended)
}

/** The runs being watched, the last one opened last: a panel and a form over it may watch the same. */
const watched: string[] = []

/** Have the stream send `id`'s stats until the function it returns is called. Leaving one run's page
 * for another's is one reopening. */
function putOnScreen(id: string) {
  watched.push(id)
  followScreen()
  return () => {
    watched.splice(watched.lastIndexOf(id), 1)
    followScreen()
  }
}

function followScreen() {
  const id = watched.at(-1) ?? null
  if (id === onScreen) return
  onScreen = id
  window.clearTimeout(reopen)
  reopen = window.setTimeout(openStream, 0)
}

/** When this tab last had the API back, after a time without its stream. */
let backAt = 0
/** It may be another API by now, and what ended meanwhile no event will tell: read the lists at once. */
function returned() {
  if (isSignedOut()) return
  backAt = Date.now()
  void refresh()
  void pollCatalog()
  if (dayOf !== null) void pollDay()
}

/** Whether these rows hold a run, not heard of before, that a schedule started: its last and next
 * run have changed, so the catalog is read at once. */
function scheduleFired(rows: A.ExecutionSummary[]): boolean {
  const known = new Set(state().executions.map((e) => e.execution_id))
  return state().loaded && rows.some((r) => r.triggered_by === 'schedule' && !known.has(r.execution_id))
}

/** What `GET /pipelines` said last, and when it was asked. It describes the code the API loaded when it
 * started: the same as long as the stream goes on, and without one nothing tells of a restart. */
let described: { list: A.PipelineList; at: number } | null = null
async function readPipelines() {
  if (described) {
    if (state().pushed && described.at >= backAt && Date.now() - described.at < RARELY_MS) return described
    void readConfig()
  }
  const at = Date.now()
  return { list: await live.read.pipelines(), at }
}

const readCatalog = () =>
  Promise.all([
    readPipelines(),
    live.read.schedules(),
    live.read.dlq('pending'),
    live.read.dlq('completed'),
    live.read.dlq('cancelled'),
    live.read.archive(),
  ])

/** How many times schedules were paused or resumed here: an answer asked for before is older than that. */
let changes = 0

const pollCatalog = inOrder(async () => {
  const asked = changes
  const answers = await readCatalog()
  return () => {
    if (asked === changes) putCatalog(answers)
  }
}, notRead('catalog'))

function putCatalog([read, schedules, queued, ran, cancelled, archive]: Awaited<ReturnType<typeof readCatalog>>) {
  described = read
  const { pipelines, problems } = read.list
  const sched = schedules.map((r) => live.toSchedule(r, state().executions))
  startedBy = {
    schedule: new Set(sched.map((s) => s.last_execution_id).filter((x): x is string => Boolean(x))),
    dlq: new Set(ran.jobs.map((d) => d.execution_id).filter((x): x is string => Boolean(x))),
  }
  commit({
    pipelines: pipelines.map((r) => live.toPipeline(r, sched)),
    schedules: sched,
    dlq: queued.jobs.map(live.toDlq),
    dlq_unread: queued.total - queued.jobs.length,
    archive: [
      ...[...ran.jobs, ...cancelled.jobs].map(live.toSettled),
      ...archive.jobs.map(live.toArchived),
    ].sort((a, b) => b.archived_at.localeCompare(a.archived_at)),
    archive_unread: [ran, cancelled, archive].reduce((n, r) => n + r.total - r.jobs.length, 0),
    problems,
  })
  failed.catalog = null
  haveRead.catalog = true
}

/** The rows a pause or resume answered with, in place of those there are. */
function putChanged(rows: A.ScheduleRow[]) {
  changes += 1
  const schedules = state().schedules.map((s) => {
    const row = rows.find((r) => r.pipeline_name === s.pipeline_name && r.schedule_name === s.schedule_name)
    // The answer does not say how the last run went.
    return row ? { ...live.toSchedule(row, []), last_state: s.last_state } : s
  })
  commit({ schedules, pipelines: state().pipelines.map((p) => ({ ...p, schedules: schedulesOf(p.name, schedules) })) })
}

/** Whose last 24 hours the Errors page asks for: every pipeline's (empty), or one's. Null: that page is
 * not open, or shows the history. */
let dayOf: string | null = null

/** Asked while that page is open only, and apart from the catalog, which a slow count over a day's
 * jobs must not hold back. */
const pollDay = inOrder(async () => {
  const pipeline = dayOf!
  const put = (change: Partial<State>) => () => {
    if (pipeline === dayOf) commit(change)
  }
  try {
    return put({ day: await live.read.day(pipeline), day_of: pipeline, day_error: null })
  } catch (err) {
    return put({ day_error: message(err) })
  }
})

/** Keep the manager's last 24 hours read while `shown`: now, and with the polls. */
export function useDay(pipeline: string, shown: boolean) {
  useEffect(() => {
    if (!shown) return
    dayOf = pipeline
    if (isLive()) void pollDay()
    return () => {
      // Nothing keeps it current from here on: opened again, the page must not show it as the last 24 hours.
      dayOf = null
      commit({ day: null, day_of: null, day_error: null })
    }
  }, [pipeline, shown])
}

/** Apart from the catalog: a manager without the route (or a probe that fails) must not stop
 * the rest of the console from loading. */
const pollHealth = inOrder(
  async () => {
    const health = await live.read.health()
    return () => commit({ health })
  },
  () => commit({ health: null }),
)

/** The deployment's level, from `GET /analytics/status`: off (a 404) is live only. Apart from
 * the catalog, like the health probe: history failing must not blank the live screens, and a
 * status that could not be read leaves the level as it was. */
let historyOff = false
const pollHistory = inOrder(
  async () => {
    // Off (a 404) is a setting of the deployment, so it is asked once per page: the browser logs
    // every 404, and a console polling for it would fill the log of a deployment without history.
    if (historyOff) return () => undefined
    const status = await live.read.historyStatus()
    if (!status) {
      historyOff = true
      return () => commit({ history: null, history_asked: true, history_unread: false, level: 'live' })
    }
    const behind = Math.max(0, ...status.streams.map((s) => s.lag_seconds))
    return () => commit({ history: status, history_asked: true, history_unread: false, level: status.telemetry ? 'telemetry' : 'history', synced_at: serverNow() - behind * 1000 })
  },
  // not answered this time: the next poll asks again
  () => commit({ history_asked: true, history_unread: state().history === null }),
)

/** How many days back a history read may go (30 in the mock). */
export function useMaxRangeDays(): number {
  return useStore((s) => s.history?.max_range_days ?? 30)
}

async function refresh(what: 'executions' | 'all' = 'executions', poll = false) {
  if (isSignedOut()) return
  if (what === 'all') {
    // Beside the lists, which wait for none of them: a slow one must not keep the console blank.
    if (dayOf !== null) void pollDay(poll)
    void pollHealth(poll)
    void pollHistory(poll)
    // The catalog first: a run is told apart by what a schedule or the DLQ started.
    await pollCatalog(poll)
  }
  // While events tell of the runs, only a purge changes the list unsaid (`returned` reads it after a gap).
  const told = state().pushed && failed.executions === null && Date.now() - listedAt < RARELY_MS
  if (!poll || !told) await pollExecutions(poll)
  commit({ poll_error: pollError(), loaded: state().loaded || (haveRead.executions && haveRead.catalog) })
}

/** What is behind this page: an API (its configuration; null: it wants a token first) or none. */
async function behindPage(): Promise<ApiConfig | null | 'demo'> {
  try {
    const cfg = await api<unknown>('/config')
    return isConfig(cfg) ? cfg : 'demo'
  } catch (err) {
    const status = err instanceof ApiError ? err.status : 0
    // 401 is the API with a token missing or revoked: live, after sign-in.
    if (status === 401) return null
    // Something answered that has no such route: the page is served without an API.
    if (status === 404) return 'demo'
    throw err
  }
}

let started = false
/** Find out whether an API is behind this page, then poll it (or run the mock ticker). */
export function start(): () => void {
  if (started) return () => undefined
  started = true
  let fast: number | undefined
  let slow: number | undefined
  const seen = () => {
    if (!isLive()) return
    openStream()
    if (!document.hidden) returned()
  }
  const goLive = (config: ApiConfig | null) => {
    commit({ source: 'live', config, poll_error: null })
    void refresh('all')
    openStream()
    document.addEventListener('visibilitychange', seen)
    fast = window.setInterval(() => !document.hidden && !state().pushed && void refresh('executions', true), 3000)
    // Until the lists have been read once there is nothing to show, so they are asked for sooner.
    let waited = 0
    slow = window.setInterval(() => {
      waited += 1
      if (document.hidden || (state().loaded && waited < 5)) return
      waited = 0
      void refresh('all', true)
    }, 3000)
  }
  let again: number | undefined
  let stopped = false
  const connect = async () => {
    try {
      const found = await behindPage()
      // The demo's code comes first: until it is there the page goes on connecting.
      const show = found === 'demo' ? (await loadDemo()).showDemo : () => goLive(found)
      if (!stopped) show()
    } catch (err) {
      if (stopped) return
      // No answer, or one that failed, says nothing about what is there: never invented data.
      commit({ poll_error: message(err) })
      again = window.setTimeout(connect, 3000)
    }
  }
  void connect()
  return () => {
    stopped = true
    started = false // React's strict mode leaves a page and opens it again
    stopDemo()
    window.clearTimeout(again)
    window.clearInterval(fast)
    window.clearInterval(slow)
    document.removeEventListener('visibilitychange', seen)
    window.clearTimeout(reopen)
    stream?.abort()
    stream = null
  }
}

/** Ask the API who it is with this token (null: the one this tab holds, if any). Throws what it
 * answered instead. */
export async function checkApi(token: string | null): Promise<ApiConfig> {
  // A header holds Latin-1 only; fetch throws on the rest, which read as an API that is down.
  if (token && [...token].some((c) => c.codePointAt(0)! > 255)) throw new ApiError(401, 'Not a token')
  const cfg = await api<unknown>('/config', { token: token ?? sessionStorage.getItem(TOKEN_KEY) ?? '' })
  if (!isConfig(cfg)) throw new ApiError(0, 'Something else answered. Is this the Reflowfy API?')
  return cfg
}

/** Keep `token` for this tab once the API takes it, and read everything again with it. */
export async function signIn(token: string): Promise<ApiConfig> {
  const cfg = await checkApi(token)
  sessionStorage.setItem(TOKEN_KEY, token)
  reloadLive()
  return cfg
}

/** Forget the token, and stop reading with it until the next sign-in. */
export function signOut() {
  dropToken()
  window.clearTimeout(reopen)
  stream?.abort()
  stream = null
}

/** Why `checkApi` failed, for the person who typed the token. */
export function refusal(err: unknown): string {
  if (err instanceof ApiError && err.status === 401) return 'The API refused this token. Check REFLOWFY_API_TOKEN on the api.'
  return message(err)
}

const readConfig = () =>
  api<unknown>('/config').then((cfg) => {
    if (!isConfig(cfg)) return
    const had = state().config
    // Another API than the one asked for its pipelines, which may be an older one behind the same address:
    // the next poll reads them again.
    if (had && had.version !== cfg.version) backAt = Date.now()
    commit({ config: cfg })
  }, () => undefined)

/** So the first screen after signing in does not wait a poll. */
export function reloadLive() {
  if (isLive()) {
    void readConfig()
    described = null
    void refresh('all')
    refused = false
    openStream()
  }
}

// ---- Actions ----------------------------------------------------------------------------------

let reread: Promise<void> = Promise.resolve()
/** Read the lists again after an action, which is done without them: they may be slow to come. */
const readAgain = (what?: 'all') => void (reread = refresh(what))
/** The lists have been read since the last action: for what must not be pressed before they show it. */
export const listsRead = () => reread

/** It may have been started or cancelled elsewhere, or moved to a later time: the list says whether it
 * still waits before the refusal does, and with it whether it can be tried again. */
async function refusedDlq(err: unknown): Promise<never> {
  await refresh('all')
  throw err
}

const liveActions: Actions = {
  async cancelExecution(id) {
    const r = await call(() => live.write.cancel(id))
    readAgain()
    return { jobs_cancelled: typeof r.cancelled_jobs === 'number' ? r.cancelled_jobs : 0 }
  },

  async pauseExecution(id) {
    await call(() => live.write.pause(id))
    readAgain()
  },

  async resumeExecution(id) {
    await call(() => live.write.resume(id))
    readAgain()
  },

  async changeLimits(id, change) {
    await call(() => live.write.changeLimits(id, change))
    readAgain()
  },

  async retryFailed(id, errorType = null, force = false) {
    const r = await call(() => live.write.retryFailed(id, errorType, force))
    if (r.requeued === 0) throw new ActionError('No failed jobs match')
    readAgain()
    return r
  },

  async retryFailedRecords(id) {
    const r = await call(() => live.write.retryFailedRecords(id))
    if (r.requeued === 0) throw new ActionError('No failed records are waiting')
    readAgain()
    return r
  },

  async forceFail(id, msg) {
    await call(() => live.write.forceFail(id, msg))
    readAgain()
  },

  async runPipeline(name, params, opts) {
    const p = state().pipelines.find((x) => x.name === name)
    if (!p) throw new ActionError(`Pipeline '${name}' not found (404)`)
    const r = await call(() => live.write.run(p, params, opts.mode, opts))
    readAgain()
    return r.execution_id
  },

  async searchableSources() {
    try {
      const r = await call(live.read.searchableSources)
      return r.enabled ? r.sources : null
    } catch (err) {
      if (err instanceof ActionError && err.status === 404) return null
      throw err
    }
  },

  async searchRecords(search) {
    return call(() => live.write.searchRecords(search))
  },

  async runFound(name, found, params, opts) {
    const { mode, ...options } = opts
    const r = await call(() => live.write.runFound(live.foundBody(name, found, params, mode, options)))
    readAgain()
    return r.execution_id
  },

  async pauseSchedules(pipeline, schedule, reason) {
    const r = await call(() => live.write.pauseSchedules(pipeline, schedule, reason))
    putChanged(r.schedules)
    readAgain('all')
    return r.changed.length
  },

  async resumeSchedules(pipeline, schedule) {
    const r = await call(() => live.write.resumeSchedules(pipeline, schedule))
    putChanged(r.schedules)
    readAgain('all')
    return r.changed.length
  },

  async changeSchedules(picked, reason) {
    const answers = await Promise.allSettled(
      picked.map((s) => call(() => (reason === null ? live.write.resumeSchedules(s.pipeline_name, s.schedule_name) : live.write.pauseSchedules(s.pipeline_name, s.schedule_name, reason)))),
    )
    putChanged(answers.flatMap((a) => (a.status === 'fulfilled' ? a.value.schedules : [])))
    readAgain('all')
    return answers.flatMap((a, i) => (a.status === 'rejected' ? [{ schedule: picked[i], why: failure(a.reason) }] : []))
  },

  async cancelDlq(jobId) {
    await call(() => live.write.cancelDlq(jobId)).catch(refusedDlq)
    readAgain('all')
  },

  async dispatchDlq(jobId) {
    const r = await call(() => live.write.dispatchDlq(jobId)).catch(refusedDlq)
    const id = r.execution_id ?? r.execution_ids[0]
    if (!id) return refusedDlq(new ActionError('The DLQ job started no run'))
    readAgain('all')
    return id
  },

  async scheduleDlq(pipeline, payload, at, options) {
    const r = await call(() => live.write.scheduleDlq(pipeline, payload, at, options))
    readAgain('all')
    return r.warnings ?? []
  },
}

const actions = () => (isLive() ? liveActions : demo().demoActions)
export const cancelExecution: Actions['cancelExecution'] = (...args) => actions().cancelExecution(...args)
export const pauseExecution: Actions['pauseExecution'] = (...args) => actions().pauseExecution(...args)
export const resumeExecution: Actions['resumeExecution'] = (...args) => actions().resumeExecution(...args)
export const changeLimits: Actions['changeLimits'] = (...args) => actions().changeLimits(...args)
export const retryFailed: Actions['retryFailed'] = (...args) => actions().retryFailed(...args)
export const retryFailedRecords: Actions['retryFailedRecords'] = (...args) => actions().retryFailedRecords(...args)
export const forceFail: Actions['forceFail'] = (...args) => actions().forceFail(...args)
export const runPipeline: Actions['runPipeline'] = (...args) => actions().runPipeline(...args)
export const searchableSources: Actions['searchableSources'] = (...args) => actions().searchableSources(...args)
export const searchRecords: Actions['searchRecords'] = (...args) => actions().searchRecords(...args)
export const runFound: Actions['runFound'] = (...args) => actions().runFound(...args)
export const pauseSchedules: Actions['pauseSchedules'] = (...args) => actions().pauseSchedules(...args)
export const resumeSchedules: Actions['resumeSchedules'] = (...args) => actions().resumeSchedules(...args)
export const changeSchedules: Actions['changeSchedules'] = (...args) => actions().changeSchedules(...args)
export const cancelDlq: Actions['cancelDlq'] = (...args) => actions().cancelDlq(...args)
export const dispatchDlq: Actions['dispatchDlq'] = (...args) => actions().dispatchDlq(...args)
export const scheduleDlq: Actions['scheduleDlq'] = (...args) => actions().scheduleDlq(...args)

/** What an archived run was queued with, whole. */
export const queuedParams = (j: ArchivedDlqJob) => call(() => live.read.queued(j)).then((r) => r.job_payload)

// ---- Reads that are routes of their own when live ----------------------------------------------

export const errorsFor: Demo['errorsFor'] = (e) => demo().errorsFor(e)

/** The error groups of a run's failed jobs, as `ask` reads them: null until it has answered. */
function useErrorRead(e: Execution | undefined, ask: (e: Execution) => Promise<ErrorGroup[]>): { groups: ErrorGroup[] | null; failed: boolean; again: () => void } {
  const liveMode = useStore((s) => s.source === 'live')
  const failed = e?.jobs.failed ?? 0
  const signal = e ? [failed, triesOf(e)].join() : ''
  // Fewer failed jobs are a retry's: the groups read before it are of jobs that no longer are.
  const [seen, setSeen] = useState({ failed, retries: 0 })
  if (seen.failed !== failed) setSeen({ failed, retries: seen.retries + (failed < seen.failed ? 1 : 0) })
  const { now, again } = useRunRead(liveMode && e && failed > 0 ? `${e.execution_id} ${seen.retries}` : null, signal, EVERY_JOB_MS, () => ask(e!))
  if (!e || failed === 0) return { groups: [], failed: false, again }
  const groups = liveMode ? (now?.data ?? null) : demo().errorsFor(e)
  return { groups, failed: groups === null && Boolean(now?.error), again }
}

/** The error groups as `/errors` gives them. */
export const useErrorGroups = (e: Execution | undefined) => useErrorRead(e, (run) => live.read.errors(run.execution_id).then(live.toErrorGroups))

/** The error groups as far as they are known, of a run that Postgres purged too: none until read. */
export function useErrors(e: Execution | undefined): ErrorGroup[] {
  const { groups } = useErrorRead(e, async (run) => {
    try {
      return live.toErrorGroups(await live.read.errors(run.execution_id))
    } catch (err) {
      if (!(err instanceof ApiError && err.status === 404 && state().history)) throw err
      return live.toErrorGroups(await live.read.pastErrors(run.execution_id, run.jobs.failed))
    }
  })
  return groups ?? []
}

// ---- The Executions list: one page of GET /executions/page -------------------------------

/** Which list `useExecutionPage` reads: a cursor of one means nothing to another. */
export function useExecutionList(): 'mock' | 'postgres' | 'history' {
  return useStore((s) => (s.source !== 'live' ? 'mock' : s.history && !s.history_down ? 'history' : 'postgres'))
}

/** A page of executions: the manager's when live (read again every 3 s), the mock's
 * otherwise. `more` says whether there is a page after it; `note`, what the rows shown leave out. */
export function useExecutionPage(f: ExecutionFilters, size: number) {
  const liveMode = useStore((s) => s.source === 'live')
  // With history on, the list is the merged one: any range the history keeps, one cursor. A
  // cursor belongs to the store that made it, so nothing is read before the store is known.
  const maxDays = useStore((s) => (s.source === 'live' && s.history && !s.history_down ? s.history.max_range_days : null))
  const down = useStore((s) => s.source === 'live' && s.history !== null && s.history_down)
  const asked = useStore((s) => s.history_asked)
  const all = useStore((s) => s.executions)
  const key = JSON.stringify(f)
  const [fetched, setFetched] = useState<{ key: string; rows: Execution[] | null; next: string | null; error: string | null } | null>(null)
  const days = useStore((s) => s.history?.max_range_days ?? 0)
  // Asked with the list's own query: a lighter one may be answered while this one still is not, and
  // the page would go back and forth between the two stores.
  useEffect(() => {
    if (!down) return
    const filters = JSON.parse(key) as ExecutionFilters
    const probe = () =>
      !document.hidden &&
      void live.read.historyExecutionPage(historyExecutionQuery({ ...filters, before: null }, size, days, serverNow())).then(() => commit({ history_down: false }), () => undefined)
    probe()
    const t = window.setInterval(probe, 15_000)
    return () => window.clearInterval(t)
  }, [down, key, size, days])
  useEffect(() => {
    if (!liveMode || !asked) return
    const filters = JSON.parse(key) as ExecutionFilters
    let alive = true
    let shown = false
    let read = { pushes, at: 0 }
    const show = (rows: Execution[], next: string | null) => {
      if (!alive) return
      shown = true
      setFetched({ key, rows, next, error: null })
    }
    const failed = (err: unknown) => {
      if (!alive) return
      // Only ClickHouse is away, and nothing is shown yet: Postgres still has the newest runs. A
      // later page cannot go on there, for its cursor is the history's.
      if (maxDays !== null && !shown && filters.before === null && err instanceof ApiError && err.status === 503) return commit({ history_down: true })
      setFetched((last) => (last?.key === key ? { ...last, error: message(err) } : { key, rows: null, next: null, error: message(err) }))
    }
    const known = () => new Map(state().executions.map((e) => [e.execution_id, e]))
    const tick = inOrder(async () => {
      read = { pushes, at: Date.now() }
      if (maxDays === null) {
        const answer = await live.read.sortedExecutionPage(executionQuery(filters, size, serverNow()))
        return () => {
          const prev = known()
          show(answer.items.map((r) => live.toExecution(r, prev.get(String(r.execution_id)), startedBy.schedule, startedBy.dlq, r.execution_id === onScreen)), answer.next_cursor)
        }
      }
      const answer = await live.read.historyExecutionPage(historyExecutionQuery(filters, size, maxDays, serverNow()))
      return () => {
        const prev = known()
        show(answer.executions.map((r) => live.fromHistory(r, prev.get(r.execution_id), startedBy.schedule, startedBy.dlq, r.execution_id === onScreen)), answer.next_cursor)
      }
    }, failed)
    void tick()
    const t = window.setInterval(() => {
      // Nothing changed since: only what no event tells (a purge, a page of older rows) is left.
      if (document.hidden || (state().pushed && read.pushes === pushes && Date.now() - read.at < 15_000)) return
      void tick(true)
    }, 3000)
    return () => {
      alive = false
      window.clearInterval(t)
    }
  }, [liveMode, asked, key, size, maxDays])
  const mock = useMemo(
    () => (liveMode ? null : demo().mockExecutionPage(all, JSON.parse(key) as ExecutionFilters, size + 1, Date.now())),
    [liveMode, all, key, size],
  )
  const answered = fetched?.key === key ? fetched : null
  // A row on the page is shown as it is now, and so is the order where it goes by what a run changes;
  // which runs are on the page is read again within 3 s.
  const now = useMemo(() => new Map(all.map((e) => [e.execution_id, e])), [all])
  const rows = mock ? mock.slice(0, size) : (answered?.rows ?? []).map((e) => now.get(e.execution_id) ?? e)
  if (!mock && MOVING.includes(f.sort)) rows.sort(inOrderOf(f, serverNow()))
  const error = mock ? null : (answered?.error ?? null)
  const next = mock ? (mock.length > size ? mock[size - 1].execution_id : null) : (answered?.next ?? null)
  return {
    rows,
    /** What `before` is for the page after this one; null on the last page. */
    next,
    more: next !== null,
    loading: !mock && !answered,
    /** While loading: the rows of the list shown before. */
    old: mock || answered ? [] : (fetched?.rows ?? []),
    /** Why there is nothing to show. */
    error: answered?.rows ? null : error,
    note: error
      ? `This is the last answer. The list could not be read again: ${error}`
      : down
        ? 'The run history (ClickHouse) does not answer. Only the runs Postgres still holds are listed: older ones are missing.'
        : null,
  }
}

/** How often the counts beside the list are read again while it is open: they are of every run, so
 * they cost the manager more than a page does. */
const COUNTS_MS = 10_000

/** How many runs the list has with these filters, and with each other choice of one. `total` is null
 * until it is known for the filters as they are; the choices keep the counts read last meanwhile. */
export function useRunCounts(f: ExecutionFilters): { total: number | null; counts: A.RunCounts | null } {
  const list = useExecutionList()
  const asked = useStore((s) => s.history_asked)
  const maxDays = useStore((s) => s.history?.max_range_days ?? 0)
  const all = useStore((s) => s.executions)
  // The order and the page change neither.
  const key = JSON.stringify({ ...f, ...{ sort: 'created_at', order: 'desc', before: null } })
  const [fetched, setFetched] = useState<{ key: string; counts: A.RunCounts } | null>(null)
  useEffect(() => {
    if (list === 'mock' || !asked) return
    const filters = JSON.parse(key) as ExecutionFilters
    let alive = true
    let read = { pushes, at: 0 }
    const tick = inOrder(async () => {
      read = { pushes, at: Date.now() }
      const counts = await (list === 'history'
        ? live.read.historyRunCounts(historyCountsQuery(filters, maxDays, serverNow()))
        : live.read.runCounts(countsQuery(filters, serverNow())))
      return () => {
        if (alive) setFetched({ key, counts })
      }
    })
    void tick()
    const t = window.setInterval(() => {
      if (document.hidden || (state().pushed && read.pushes === pushes && Date.now() - read.at < 6 * COUNTS_MS)) return
      void tick(true)
    }, COUNTS_MS)
    return () => {
      alive = false
      window.clearInterval(t)
    }
  }, [list, asked, key, maxDays])
  const mock = useMemo(() => (list === 'mock' ? demo().mockRunCounts(all, JSON.parse(key) as ExecutionFilters, Date.now()) : null), [list, all, key])
  const counts = mock ?? fetched?.counts ?? null
  return { counts, total: mock?.total ?? (fetched?.key === key ? fetched.counts.total : null) }
}

// ---- The jobs of a run -----------------------------------------------------------------------

/** How often a list that takes the manager a look at every job of the run is read again while the
 * run goes on: one of 200,000 jobs takes it half a second. */
const EVERY_JOB_MS = 5000

/** What `ask` answers for `key` (null: nothing is asked), read again when `signal` changes: one
 * request at a time, `gap` ms apart. What was read stays beside the error of a later read. */
function useRunRead<T>(key: string | null, signal: string, gap: number, ask: () => Promise<T>) {
  const [read, setRead] = useState<{ key: string; data: T | null; error: string | null } | null>(null)
  const [asked, setAsked] = useState(0)
  const latest = useRef({ ask, signal })
  const moved = useRef(() => {})
  useEffect(() => {
    latest.current = { ask, signal }
    moved.current()
  })
  useEffect(() => {
    if (key === null) return
    let alive = true
    let timer: number | undefined
    let at = 0
    let busy = false
    let sent = 0
    let seen = ''
    const go = async () => {
      timer = undefined
      const mine = ++sent
      busy = true
      at = Date.now()
      seen = latest.current.signal
      const answer = await latest.current.ask().then(
        (data) => ({ key, data, error: null }),
        (err: unknown) => ({ key, data: null, error: message(err) }),
      )
      // A later request was sent, for this one was taken for lost.
      if (!alive || sent !== mine) return
      busy = false
      setRead((before) => (answer.error !== null && before?.key === key ? { ...answer, data: before.data } : answer))
      next()
    }
    const next = () => {
      if (timer !== undefined || seen === latest.current.signal || (busy && Date.now() - at < LOST_MS)) return
      timer = window.setTimeout(() => void go(), Math.max(0, at + gap - Date.now()))
    }
    void go()
    moved.current = next
    return () => {
      alive = false
      window.clearTimeout(timer)
      moved.current = () => {}
    }
  }, [key, gap, asked])
  const now = read !== null && read.key === key ? read : null
  const again = () => {
    setRead(null)
    setAsked((n) => n + 1)
  }
  return { now, last: read?.data ?? null, again }
}

/** When the run ended and how often it was retried: as many jobs may fail again in a retry, each with
 * another time and error, and the counts are the same then. */
const triesOf = (e: Execution) => [e.completed_at, e.idle_periods.length].join()
/** What says that the run's jobs have changed: how many are in each state, and its tries. */
export const movesOf = (e: Execution) => [...JOB_STATES.map((s) => e.jobs[s]), triesOf(e)].join()

/** A page of a run's jobs with these filters, how many there are, and how many each other choice of a
 * filter would show: derived in the mock, `GET …/jobs` and `…/jobs/counts` when live. */
export function useJobs(e: Execution | undefined, f: JobFilters, offset: number, limit: number, enabled = true) {
  const liveMode = useStore((s) => s.source === 'live')
  const own = byStateOnly(f)
  const id = liveMode && enabled ? e?.execution_id : undefined
  // Read again when its jobs changed, not on every poll.
  const signal = e ? movesOf(e) : ''
  const query = jobsQuery(f, offset, limit)
  const counted = jobCountsQuery(f)
  const same = JSON.stringify([id, counted])
  // The run itself counts only its states: how many jobs any other filter leaves is asked with them.
  const page = useRunRead(id ? JSON.stringify([id, query]) : null, signal, own && f.sort === 'created_at' ? 0 : EVERY_JOB_MS, async () => {
    const [rows, counts] = await Promise.all([live.read.jobs(id!, query), own ? null : live.read.jobCounts(id!, counted)])
    return { jobs: rows.map(live.toJob), counts, same }
  })
  // Also with no filter: jobs in any state may have an error (a retry that was cancelled).
  const beside = useRunRead(id && own ? same : null, signal, EVERY_JOB_MS, () => live.read.jobCounts(id!, counted))
  const key = JSON.stringify(f)
  const mock = useMemo(() => (!liveMode && enabled && e ? demo().mockJobs(e, JSON.parse(key) as JobFilters, offset, limit) : null), [liveMode, enabled, e, key, offset, limit])

  const read = page.now?.data ?? null
  const counts = mock?.counts ?? (own ? beside.now?.data : read?.counts) ?? page.last?.counts ?? beside.last
  const ofRun = !e ? 0 : f.states.length === 0 ? e.total_jobs : f.states.reduce((n, s) => n + e.jobs[s], 0)
  // Before its /stats is read a run does not know how many of its jobs are in each state.
  const known = own && (f.states.length === 0 || e?.stats_read)
  const told = known ? ofRun : own ? (beside.now?.data?.total ?? null) : page.last?.same === same ? (page.last.counts?.total ?? null) : null
  // The run goes on after the page was read: a page that is not full says itself how many jobs there were.
  const upTo = offset + (read?.jobs.length ?? 0)
  const last = read !== null && read.jobs.length < limit && (read.jobs.length > 0 || offset === 0)
  const total = mock ? mock.counts.total : last ? upTo : told === null ? null : read ? Math.max(told, upTo) : told
  const again = () => {
    page.again()
    beside.again()
  }
  const errorTypes = counts?.error_types ?? null
  const shown = { total, states: own && e?.stats_read ? e.jobs : (counts?.states ?? null), errorTypes, /** The counts could not be read. */ uncounted: !mock && Boolean((own ? beside : page).now?.error), again }
  if (mock) return { ...shown, jobs: mock.jobs, old: [], loading: false, error: null }
  return {
    ...shown,
    jobs: read?.jobs ?? [],
    /** While loading: the jobs of the page shown before. */
    old: page.now ? [] : (page.last?.jobs ?? []),
    loading: id !== undefined && !page.now,
    error: page.now?.error ?? null,
  }
}

/** Keep an open execution current: its stats pushed, or `/stats` every 2 s while they are not.
 * 'missing' once it answers 404, 'unread' while it only fails. */
export function useWatchExecution(id: string): 'ready' | 'loading' | 'missing' | 'unread' {
  const liveMode = useStore((s) => s.source === 'live')
  const probing = useStore((s) => s.source === 'probing')
  const present = useStore((s) => s.executions.some((e) => e.execution_id === id))
  const read = useStore((s) => s.executions.some((e) => e.execution_id === id && e.stats_read))
  const [missing, setMissing] = useState<string | null>(null)
  const [unread, setUnread] = useState<string | null>(null)
  useEffect(() => {
    if (!liveMode || !id) return
    let alive = true
    const leave = putOnScreen(id)
    const tick = () =>
      readStats(id).catch((err: unknown) => {
        if (alive) (err instanceof ApiError && err.status === 404 ? setMissing : setUnread)(id)
      })
    void tick()
    const t = window.setInterval(() => !document.hidden && !state().pushed && void tick(), 2000)
    return () => {
      alive = false
      leave()
      window.clearInterval(t)
    }
  }, [liveMode, id])
  if (probing) return 'loading'
  if (!liveMode) return present ? 'ready' : 'missing'
  if (missing === id) return 'missing'
  if (unread === id && !read) return 'unread'
  return present ? 'ready' : 'loading'
}

const BOARD_RUNS = 8
/** Read `/stats` of the first open runs of a board, every 10 s: a row of the list does not say how
 * much of a run is in flight, nor how fast it goes. */
export function useStatsOf(rows: Execution[]) {
  const liveMode = useStore((s) => s.source === 'live')
  const ids = rows.filter((e) => isOpen(e.state)).slice(0, BOARD_RUNS).map((e) => e.execution_id).join(',')
  useEffect(() => {
    if (!liveMode || !ids) return
    const tick = () => {
      if (document.hidden) return
      for (const id of ids.split(',')) void readStats(id).catch(() => undefined)
    }
    // Zooming and moving pass over many runs: those it stops at are asked for.
    const first = window.setTimeout(tick, 250)
    const t = window.setInterval(tick, 10_000)
    return () => {
      window.clearTimeout(first)
      window.clearInterval(t)
    }
  }, [liveMode, ids])
}

/** `/stats` of one run, as old as the question. */
async function readStats(id: string) {
  const asked = ++clock
  applyStats(await live.read.stats(id), asked)
}

const SERVICE_NAMES: Record<string, string> = { manager: 'Manager', postgres: 'Postgres', kafka: 'Kafka', workers: 'Workers' }

/** Each service: the health probe's, or what the polls themselves say. */
export function services(health: SystemHealth | null): HealthComponent[] {
  if (!isLive()) return demo().MOCK_SERVICES
  const { poll_error, config, loaded } = state()
  const down = Boolean(poll_error)
  const api: HealthComponent = {
    name: 'API',
    status: down ? 'degraded' : 'ok',
    detail: config ? `reflowfy-api ${config.version}` : 'answering',
  }
  // Nothing is known of the manager before its first answer.
  if (!health && !down && !loaded) return [api]
  return health && !down
    ? [api, ...health.components.map((c) => ({ ...c, name: SERVICE_NAMES[c.name] ?? c.name }))]
    : [api, { name: 'Manager', status: down ? 'down' : 'ok', detail: down ? (poll_error ?? '') : 'answering through the API' }]
}
