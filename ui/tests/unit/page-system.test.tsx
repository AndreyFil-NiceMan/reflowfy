import { screen, within } from '@testing-library/react'
import { describe, expect, it } from 'vitest'
import { DLQ } from '../../src/api/mockData'
import { fakeApi, noApi } from './fakeApi'
import { onSource, renderAt, titled } from './render'

const stat = (k: string) => screen.getByText(k).closest('.stat') as HTMLElement
const region = (name: string) => screen.getByRole('region', { name })

describe('System on the mock', () => {
  it('shows services, workers, the sync and the pods with telemetry on', async () => {
    noApi()
    await renderAt('/system')
    await onSource('mock')
    await titled('System')
    expect(screen.getByText('History + telemetry')).toBeInTheDocument()
    expect(within(screen.getByRole('list', { name: 'Service health' })).getAllByRole('listitem').length).toBeGreaterThan(0)
    expect(stat('Workers online')).toHaveTextContent('6')
    expect(stat('DLQ depth')).toHaveTextContent(String(DLQ.length))
    expect(stat('DLQ depth')).toHaveTextContent('1 due now')
    expect(stat('Log lines dropped · 24 h')).toHaveTextContent('ElasticLogHandler queue never full')
    expect(stat('History sync lag')).toHaveTextContent('every 10 s')
    expect(within(region('History sync')).getAllByRole('row').length).toBeGreaterThan(1)
    expect(within(region('Pods')).getAllByRole('row').length).toBeGreaterThan(1)
  })

  it('shows what history alone turns on', async () => {
    noApi()
    const { store } = await renderAt('/system')
    await onSource('mock')
    store.setLevel('history')
    expect(await screen.findByText('History (ClickHouse)')).toBeInTheDocument()
    expect(stat('Workers online')).toHaveTextContent('needs telemetry')
    expect(region('Pods')).toHaveTextContent('Needs telemetry (the collector)')
    expect(within(region('History sync')).getAllByRole('row').length).toBeGreaterThan(1)
  })
})

describe('System on the API', () => {
  it('needs history and telemetry for the sync and the pods', async () => {
    fakeApi()
    await renderAt('/system')
    await onSource('live')
    expect(screen.getByText('Live only (Postgres)')).toBeInTheDocument()
    expect(stat('History sync lag')).toHaveTextContent('analytics off')
    expect(region('History sync')).toHaveTextContent('Needs analytics (ClickHouse history)')
    expect(region('Pods')).toHaveTextContent('Needs telemetry (the collector)')
    expect(stat('DLQ depth')).toHaveTextContent('0 due now')
  })
})
