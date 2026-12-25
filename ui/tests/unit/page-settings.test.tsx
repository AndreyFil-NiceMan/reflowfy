import { screen, waitFor, within } from '@testing-library/react'
import { describe, expect, it, vi } from 'vitest'
import { fakeApi, history, historyStatus, noApi } from './fakeApi'
import { onSource, renderAt, titled, toastSays } from './render'

const about = () => screen.getByRole('region', { name: 'About this console' })
const levels = () => screen.getByRole('group', { name: 'Data level' })

describe('Settings on the mock', () => {
  it('has no API to test, and no token to ask for', async () => {
    noApi()
    await renderAt('/settings')
    await onSource('mock')
    await titled('Settings')
    expect(screen.getByRole('region', { name: 'Session' })).toHaveTextContent('None behind this page')
    expect(screen.queryByRole('button', { name: 'Test connection' })).not.toBeInTheDocument()
    expect(about()).toHaveTextContent('Demo: there is no API behind this page')
    expect(about()).toHaveTextContent(/API\s*none/)
  })

  it('brings up the section its address names, also when it is open already', async () => {
    noApi()
    const seen: string[] = []
    const scroll = vi.spyOn(HTMLElement.prototype, 'scrollIntoView').mockImplementation(function (this: HTMLElement) {
      seen.push(this.id)
    })
    const { router } = await renderAt('/system')
    await onSource('mock')
    await router.navigate('/settings#data')
    await waitFor(() => expect(seen).toEqual(['data']))
    await router.navigate('/settings#data')
    await waitFor(() => expect(seen).toEqual(['data', 'data']))
    scroll.mockRestore()
  })

  it('switches the data level the screens are shown at', async () => {
    noApi()
    const { user } = await renderAt('/settings')
    await onSource('mock')
    const button = (name: RegExp) => within(levels()).getByRole('button', { name })
    expect(button(/History \+ telemetry/)).toHaveAttribute('aria-pressed', 'true')
    await user.click(button(/Live only/))
    expect(button(/Live only/)).toHaveAttribute('aria-pressed', 'true')
    expect(button(/History \+ telemetry/)).toHaveAttribute('aria-pressed', 'false')
    await user.click(button(/^History \(ClickHouse\)/))
    expect(button(/^History \(ClickHouse\)/)).toHaveAttribute('aria-pressed', 'true')
  })
})

describe('Settings on the API', () => {
  it('names the API and whether it wants a token', async () => {
    fakeApi()
    await renderAt('/settings')
    await onSource('live')
    await waitFor(() => expect(about()).toHaveTextContent('reflowfy-api 9.9.9 · no token set'))
    expect(about()).toHaveTextContent('Live: every screen reads this deployment through its API')
  })

  it('says where the logs are read, or that nothing says so', async () => {
    const api = fakeApi()
    const first = await renderAt('/settings')
    await onSource('live')
    expect(screen.getByText(/KIBANA_URL is not set on the API/)).toBeInTheDocument()
    first.unmount()
    api.db.config = { ...api.db.config!, kibana_url: 'https://kibana.example' }
    await renderAt('/settings')
    await screen.findByText('https://kibana.example')
  })

  it('says a token is required', async () => {
    fakeApi({ token: 't0k' })
    sessionStorage.setItem('reflowfy.token', 't0k')
    await renderAt('/settings')
    await onSource('live')
    await waitFor(() => expect(about()).toHaveTextContent('reflowfy-api 9.9.9 · token required'))
  })

  it('tests the connection for real, and says what failed', async () => {
    const api = fakeApi()
    const { user } = await renderAt('/settings')
    await onSource('live')
    const test = await screen.findByRole('button', { name: 'Test connection' })
    expect(screen.getByRole('region', { name: 'Session' })).toHaveTextContent('Not needed')
    expect(screen.queryByLabelText('Use another token')).not.toBeInTheDocument()
    await user.click(test)
    expect(await screen.findByText('reflowfy-api 9.9.9 answered')).toBeInTheDocument()
    api.fail('GET', /^\/config$/, 503, { detail: 'starting' })
    await user.click(test)
    expect(await screen.findByText('starting')).toBeInTheDocument()
  })

  it('keeps another token only once the API takes it', async () => {
    const api = fakeApi({ token: 't0k' })
    sessionStorage.setItem('reflowfy.token', 't0k')
    const { user } = await renderAt('/settings')
    await onSource('live')
    const field = await screen.findByLabelText('Use another token')
    expect(field).toHaveAttribute('type', 'password')
    await user.click(screen.getByRole('button', { name: 'Show token' }))
    expect(field).toHaveAttribute('type', 'text')

    await user.type(field, 'wrong')
    await user.click(screen.getByRole('button', { name: 'Use this token' }))
    expect(await screen.findByText(/The API refused this token/)).toBeInTheDocument()
    expect(sessionStorage.getItem('reflowfy.token')).toBe('t0k')

    api.token = 'n3w'
    await user.clear(field)
    await user.type(field, 'n3w')
    await user.click(screen.getByRole('button', { name: 'Use this token' }))
    await toastSays('This tab now uses the new token.')
    expect(sessionStorage.getItem('reflowfy.token')).toBe('n3w')
  })

  it('shows what is on, without the demo switch, and the retention the deployment keeps', async () => {
    const api = fakeApi()
    api.db.history = history({ status: historyStatus({ retention_days: 14 }) })
    const { user, router } = await renderAt('/settings')
    await onSource('live')
    await screen.findByText(/History 14 days/)
    expect(screen.queryByRole('group', { name: 'Data level' })).not.toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: 'About' }))
    expect(router.state.location.pathname).toBe('/settings')
  })
})
