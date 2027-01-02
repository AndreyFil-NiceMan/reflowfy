import { screen, within } from '@testing-library/react'
import { describe, expect, it } from 'vitest'
import { DLQ } from '../../src/api/mockData'
import { dlqRow, fakeApi, history, historyStatus, noApi, processUsage, systemHealth } from './fakeApi'
import { onSource, renderAt, titled } from './render'

const stat = (k: string) => screen.getByText(k).closest('[data-slot=card]') as HTMLElement
const region = (name: string) => screen.getByRole('region', { name })

describe('System on the mock', () => {
  it('shows services, workers, the sync and the processes with telemetry on', async () => {
    noApi()
    await renderAt('/system')
    await onSource('mock')
    await titled('System')
    expect(screen.getByText('History + telemetry')).toBeInTheDocument()
    expect(within(screen.getByRole('list', { name: 'Service health' })).getAllByRole('listitem').length).toBeGreaterThan(0)
    expect(stat('Workers online')).toHaveTextContent('6')
    expect(stat('DLQ depth')).toHaveTextContent(String(DLQ.length))
    expect(stat('DLQ depth')).toHaveTextContent('1 due now')
    expect(stat('Log lines dropped · 24 h')).toHaveTextContent('0none was lost')
    expect(stat('History sync lag')).toHaveTextContent('every 10 s')
    expect(within(region('History sync')).getAllByRole('row').length).toBeGreaterThan(1)
    expect(within(region('Processes')).getAllByRole('row').length).toBeGreaterThan(1)
  })

  it('shows what history alone turns on', async () => {
    noApi()
    const { store } = await renderAt('/system')
    await onSource('mock')
    store.setLevel('history')
    expect(await screen.findByText('History (ClickHouse)')).toBeInTheDocument()
    // GET /system/health is there at every level.
    expect(stat('Workers online')).toHaveTextContent('6')
    expect(stat('Log lines dropped · 24 h')).toHaveTextContent('needs telemetry')
    expect(region('Processes')).toHaveTextContent('Needs telemetry (the collector)')
    expect(within(region('History sync')).getAllByRole('row').length).toBeGreaterThan(1)
  })
})

describe('System on the API', () => {
  it('needs history and telemetry for the sync and the processes', async () => {
    fakeApi()
    await renderAt('/system')
    await onSource('live')
    expect(screen.getByText('Live only (Postgres)')).toBeInTheDocument()
    expect(stat('History sync lag')).toHaveTextContent('analytics off')
    expect(region('History sync')).toHaveTextContent('Needs analytics (ClickHouse history)')
    expect(region('Processes')).toHaveTextContent('Needs telemetry (the collector)')
    expect(stat('DLQ depth')).toHaveTextContent('0 due now')
  })
})

describe('System counts the DLQ', () => {
  it('with the runs beyond those it reads', async () => {
    const api = fakeApi()
    api.db.dlq = Array.from({ length: 612 }, (_, i) => dlqRow({ id: i + 1, scheduled_at: '2026-12-01T10:00:00' }))
    await renderAt('/system')
    await onSource('live')
    expect(stat('DLQ depth')).toHaveTextContent('612at least 500 due now')
    expect(screen.getByLabelText('at least 500 due')).toHaveTextContent('500+')
  })
})

describe('System reads GET /system/health', () => {
  it('lists the services and each worker, its partitions and what it runs', async () => {
    const fake = fakeApi()
    fake.db.health = systemHealth()
    await renderAt('/system')
    await onSource('live')
    const services = screen.getByRole('list', { name: 'Service health' })
    await within(services).findByText('Kafka')
    expect(within(services).getAllByRole('listitem').map((li) => li.textContent)).toEqual([
      expect.stringContaining('reflowfy-api 9.9.9'),
      expect.stringContaining('reflow-manager 9.9.9'),
      expect.stringContaining('31 of 200 connections'),
      expect.stringContaining('reflow.jobs lag 2,184'),
      expect.stringContaining('partition 2 held by no worker'),
    ])
    expect(within(within(services).getByText('Workers').closest<HTMLElement>('[role=listitem]')!).getByRole('img', { name: 'degraded' })).toBeInTheDocument()
    expect(stat('Workers online')).toHaveTextContent('2')
    expect(stat('Workers online')).toHaveTextContent('1 busy · 3 partitions')
    const rows = within(region('Workers')).getAllByRole('row').slice(1)
    expect(rows.map((r) => r.textContent)).toEqual([
      expect.stringMatching(/worker-a.*online.*0.*j-0042.*41 · 2/),
      expect.stringMatching(/worker-b.*online.*1.*idle/),
      expect.stringMatching(/worker-c.*stale.*2.*idle.*41 · 0/),
    ])
    // The cell counts completed and failed; every outcome the worker counted is in its title.
    expect(within(rows[0]).getByRole('cell', { name: '41 · 2' })).toHaveAttribute('title', 'completed 41 · failed 2 · redelivered 1')
    expect(fake.sent('GET', /^\/system\/health$/).length).toBeGreaterThan(0)
  })

  it('says a local deployment has no worker processes', async () => {
    const fake = fakeApi()
    fake.db.health = systemHealth({
      status: 'ok',
      mode: 'local',
      components: [
        { name: 'manager', status: 'ok', detail: 'reflow-manager 9.9.9' },
        { name: 'postgres', status: 'ok', detail: '4 of 100 connections · 0.8 ms' },
        { name: 'workers', status: 'ok', detail: 'jobs run in the manager (local mode)' },
      ],
      workers: [],
    })
    await renderAt('/system')
    await onSource('live')
    expect(await within(region('Workers')).findByText(/the manager runs every job itself/)).toBeInTheDocument()
    expect(stat('Workers online')).toHaveTextContent('local mode: the manager runs the jobs')
    expect(screen.getByRole('list', { name: 'Service health' })).toHaveTextContent('jobs run in the manager (local mode)')
  })

  it('says when no worker reported in the last hour', async () => {
    const fake = fakeApi()
    fake.db.health = systemHealth({ workers: [] })
    const { unmount } = await renderAt('/system')
    await onSource('live')
    expect(await within(region('Workers')).findByText('No worker has reported in the last hour.')).toBeInTheDocument()
    unmount()
  })

  it('does not count workers it could not read', async () => {
    const fake = fakeApi()
    fake.db.health = systemHealth({
      status: 'down',
      components: [
        { name: 'postgres', status: 'down', detail: 'probe failed: OperationalError' },
        { name: 'workers', status: 'down', detail: 'unknown: worker rows unreadable' },
      ],
      workers: [],
    })
    await renderAt('/system')
    await onSource('live')
    expect(await within(region('Workers')).findByText(/The workers could not be read/)).toBeInTheDocument()
    expect(region('Workers')).not.toHaveTextContent('No worker has reported')
    expect(stat('Workers online')).toHaveTextContent('—could not be read')
  })

  it('a manager without the route: no Workers panel, the API and manager strip', async () => {
    fakeApi()
    await renderAt('/system')
    await onSource('live')
    const services = screen.getByRole('list', { name: 'Service health' })
    expect(within(services).getAllByRole('listitem')).toHaveLength(2)
    expect(screen.queryByRole('region', { name: 'Workers' })).toBeNull()
  })
})

describe('System reads GET /analytics/status', () => {
  it('shows each stream, how far behind it is and what waits to be copied', async () => {
    const fake = fakeApi()
    fake.db.history = history()
    await renderAt('/system')
    await onSource('live')
    await screen.findByText('History (ClickHouse)')
    expect(stat('History sync lag')).toHaveTextContent('4 s')
    const rows = within(region('History sync')).getAllByRole('row').slice(1)
    expect(rows.map((r) => r.textContent)).toEqual([
      expect.stringMatching(/^executionsexecutions0 s—/),
      expect.stringMatching(/^jobsjob_outcomes \+ job_steps4 s12 rows/),
      expect.stringMatching(/^pipeline_startspipeline_starts0 s—/),
    ])
    expect(region('Processes')).toHaveTextContent('Needs telemetry (the collector)')
  })

  it('names the sync\'s last failure', async () => {
    const fake = fakeApi()
    fake.db.history = history({ status: historyStatus({ last_error_type: 'SchemaNotReady', last_error_stream: 'jobs' }) })
    await renderAt('/system')
    await onSource('live')
    await screen.findByText('History (ClickHouse)')
    expect(stat('History sync lag')).toHaveTextContent('last pass failed: SchemaNotReady (jobs)')
  })
})

describe('System on a split history', () => {
  it('says what is wrong and what to do', async () => {
    const fake = fakeApi()
    fake.db.history = history({ status: historyStatus({ last_error_type: 'HistorySplit', last_error_stream: 'split' }) })
    await renderAt('/system')
    await onSource('live')
    expect(await within(region('History sync')).findByRole('alert')).toHaveTextContent(/points at one server, or at the replicas of one shard/)
    expect(stat('History sync lag')).toHaveTextContent('stopped: the history is split')
  })

  it('says beside numbers from history that they change, in place of when it synced', async () => {
    const fake = fakeApi()
    fake.db.history = history({ status: historyStatus({ last_error_type: 'HistorySplit', last_error_stream: 'split' }) })
    await renderAt('/errors')
    await onSource('live')
    expect(await screen.findByText(/history is split over several servers, so these numbers change/)).toBeInTheDocument()
    expect(screen.queryByText(/synced \d+ s ago/)).toBeNull()
  })
})

describe('System reads GET /analytics/system', () => {
  const telemetry = { status: historyStatus({ telemetry: true }) }

  it('shows what each process uses now, and one that has gone', async () => {
    const fake = fakeApi()
    fake.db.history = history({
      ...telemetry,
      system: {
        available: true,
        processes: [
          processUsage('worker-1:9100'),
          processUsage('worker-2:9100', { logs_dropped: 1200, cpu_cores: [], last_seen_at: new Date(Date.now() - 600_000).toISOString() }),
        ],
        dlq_depth: [{ at: '2026-12-22T10:00:00Z', value: 3 }],
      },
    })
    await renderAt('/system')
    await onSource('live')
    await screen.findByText('worker-1:9100')
    const rows = within(region('Processes')).getAllByRole('row').slice(1)
    expect(rows[0]).toHaveTextContent(/^worker-1:9100worker0\.25 cores256 MiB0/)
    expect(rows[1]).toHaveTextContent(/^worker-2:9100worker——1,200/)
    expect(stat('Log lines dropped · 24 h')).toHaveTextContent('1,200')
    // The table's hour, and the day the dropped lines are counted over.
    const hours = fake.sent('GET', /^\/analytics\/system$/).map((c) => Math.round((Date.now() - Date.parse(c.query.from)) / 3_600_000))
    expect(hours.sort((a, b) => a - b)).toEqual([1, 24])
  })

  it('says when nothing was scraped, and when it could not be read', async () => {
    const fake = fakeApi()
    fake.db.history = history({ ...telemetry, system: { available: true, processes: [], dlq_depth: [] } })
    const first = await renderAt('/system')
    await onSource('live')
    await screen.findByText(/Nothing was scraped in the last hour/)
    first.unmount()

    fake.fail('GET', /^\/analytics\/system$/, 503, { detail: 'ClickHouse did not answer' })
    await renderAt('/system')
    await onSource('live')
    await screen.findByText('The metrics could not be read: ClickHouse did not answer')
    expect(stat('Log lines dropped · 24 h')).toHaveTextContent('could not be read')
  })
})
