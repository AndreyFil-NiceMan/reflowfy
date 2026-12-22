import { screen, waitFor, within } from '@testing-library/react'
import { describe, expect, it } from 'vitest'
import { fakeApi, noApi } from './fakeApi'
import { onSource, renderAt, titled, toastSays } from './render'

const about = () => screen.getByRole('region', { name: 'About this console' })
const levels = () => screen.getByRole('group', { name: 'Data level' })

describe('Settings on the mock', () => {
  it('shows and hides the token, tests the connection and saves', async () => {
    noApi()
    const { user } = await renderAt('/settings')
    await onSource('mock')
    await titled('Settings')
    const token = screen.getByLabelText(/API token/)
    expect(token).toHaveAttribute('type', 'password')
    await user.type(token, 'secret')
    await user.click(screen.getByRole('button', { name: 'Show token' }))
    expect(token).toHaveAttribute('type', 'text')
    await user.click(screen.getByRole('button', { name: 'Hide token' }))
    expect(token).toHaveAttribute('type', 'password')

    await user.click(screen.getByRole('button', { name: 'Test connection' }))
    expect(screen.getByRole('button', { name: 'Testing…' })).toBeDisabled()
    await screen.findByText(/Mock API answered/)

    await user.click(screen.getByRole('button', { name: 'Save' }))
    await toastSays('Connection saved for this browser.')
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

  it('keeps the display preferences', async () => {
    noApi()
    const { user } = await renderAt('/settings')
    await onSource('mock')
    await user.selectOptions(screen.getByLabelText('Live refresh'), '0')
    expect(screen.getByLabelText('Live refresh')).toHaveValue('0')
    await user.selectOptions(screen.getByLabelText('Times'), 'utc')
    expect(screen.getByLabelText('Times')).toHaveValue('utc')
    expect(about()).toHaveTextContent('Demo: no API answered GET /config')
    expect(about()).toHaveTextContent(/API\s*none/)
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
})
