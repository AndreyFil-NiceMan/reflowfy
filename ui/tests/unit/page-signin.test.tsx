import { act, screen, waitFor, within } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { fakeApi, noApi } from './fakeApi'
import { onSource, renderAt } from './render'

const TOKEN_KEY = 'reflowfy.token'
const field = () => screen.getByLabelText('API token')
const submit = () => screen.getByRole('button', { name: /Sign in|Checking…/ })

afterEach(() => vi.useRealTimers())

async function waitForSource(text: RegExp | string) {
  await waitFor(() => expect(screen.getByRole('heading', { name: 'Sign in' }).parentElement).toHaveTextContent(text))
}

describe('Sign-in on the mock', () => {
  it('asks for a token, then accepts any', async () => {
    noApi()
    const { user, router } = await renderAt('/sign-in')
    await waitForSource('Demo data: no API behind this page')
    await user.click(submit())
    expect(screen.getByText(/Enter the API token/)).toBeInTheDocument()
    expect(field()).toHaveAttribute('aria-invalid', 'true')

    await user.type(field(), 'anything')
    expect(field()).toHaveAttribute('aria-invalid', 'false')
    await user.click(screen.getByRole('button', { name: 'Show token' }))
    expect(field()).toHaveAttribute('type', 'text')
    await user.click(screen.getByRole('button', { name: 'Hide token' }))
    expect(field()).toHaveAttribute('type', 'password')

    await user.click(submit())
    expect(sessionStorage.getItem(TOKEN_KEY)).toBe('mock')
    expect(router.state.location.pathname).toBe('/')
    await onSource('mock')
  })
})

describe('Sign-in on the API', () => {
  it('checks the token with GET /config and keeps it for the tab', async () => {
    const api = fakeApi({ token: 's3cret' })
    const { user, router } = await renderAt('/sign-in')
    await waitForSource(/^Sign inreflowfy-api$/)

    await user.type(field(), '  s3cret  ')
    await user.click(submit())
    await waitFor(() => expect(router.state.location.pathname).toBe('/'))
    expect(sessionStorage.getItem(TOKEN_KEY)).toBe('s3cret')
    await onSource('live')
    await waitFor(() => expect(api.sent('GET', /^\/pipelines$/).some((c) => c.auth === 'Bearer s3cret')).toBe(true))
  })

  it.each([
    ['%2Fexecutions%3Fstate%3Dfailed', '/executions', '?state=failed'],
    ['%2F%2Fevil.example', '/', ''],
    ['https%3A%2F%2Fevil.example', '/', ''],
  ])('goes back to the page asked for: %s', async (to, pathname, search) => {
    fakeApi({ token: 's3cret' })
    const { user, router } = await renderAt(`/sign-in?to=${to}`)
    await waitForSource('reflowfy-api')
    await user.type(field(), 's3cret')
    await user.click(submit())
    await waitFor(() => expect(router.state.location).toMatchObject({ pathname, search }))
  })

  it('leaves no sign-in page behind for Back', async () => {
    fakeApi({ token: 's3cret' })
    const { user, router } = await renderAt('/pipelines')
    await waitFor(() => expect(router.state.location).toMatchObject({ pathname: '/sign-in', search: '?to=%2Fpipelines' }))
    await user.type(await screen.findByLabelText('API token'), 's3cret')
    await user.click(submit())
    await waitFor(() => expect(router.state.location.pathname).toBe('/pipelines'))
    await act(() => router.navigate(-1))
    expect(router.state.location.pathname).toBe('/pipelines')
  })

  it('asks for nothing until signed in, and stops when signed out', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true })
    const api = fakeApi({ token: 's3cret' })
    api.streams = []
    const { user, router } = await renderAt('/sign-in')
    await waitForSource('reflowfy-api')
    const idle = async () => {
      const before = api.calls.length
      await act(async () => vi.advanceTimersByTimeAsync(40_000))
      return api.calls.length - before
    }
    expect(await idle()).toBe(0)
    expect(api.calls).toHaveLength(1) // GET /config, which said a token is needed

    await user.type(field(), 's3cret')
    await user.click(submit())
    await onSource('live')
    await waitFor(() => expect(api.streams).toHaveLength(1))
    await waitFor(() => expect(screen.getByRole('heading', { name: 'Overview' })).toBeInTheDocument())
    expect(await idle()).toBeGreaterThan(0)

    await user.click(within(screen.getByRole('complementary', { name: 'Main' })).getByRole('link', { name: 'Sign out' }))
    await waitFor(() => expect(router.state.location.pathname).toBe('/sign-in'))
    expect(api.streams.every((s) => !s.open)).toBe(true)
    expect(await idle()).toBe(0)
    // Nothing keeps the page up to date any more, so Back does not show it.
    await act(() => router.navigate(-1))
    await waitFor(() => expect(router.state.location.pathname).toBe('/sign-in'))
  })

  it('goes on reading where no token is needed', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true })
    const api = fakeApi()
    await renderAt('/sign-in')
    await waitForSource('reflowfy-api 9.9.9')
    const before = api.calls.length
    await act(async () => vi.advanceTimersByTimeAsync(10_000))
    expect(api.calls.length).toBeGreaterThan(before)
  })

  it('refuses a token no header can hold', async () => {
    const api = fakeApi({ token: 's3cret' })
    const { user } = await renderAt('/sign-in')
    await waitForSource('reflowfy-api')
    const before = api.calls.length
    await user.type(field(), 'סוד')
    await user.click(submit())
    expect(await screen.findByText(/The API refused this token/)).toBeInTheDocument()
    expect(api.calls.slice(before).filter((c) => c.path === '/config')).toEqual([])
  })

  it('names the API version it already knows', async () => {
    fakeApi()
    await renderAt('/sign-in')
    await waitForSource('reflowfy-api 9.9.9')
  })

  it('says the API refused the token', async () => {
    fakeApi({ token: 's3cret' })
    const { user, router } = await renderAt('/sign-in')
    await waitForSource('reflowfy-api')
    await user.type(field(), 'wrong')
    await user.click(submit())
    expect(await screen.findByText('The API refused this token. Check REFLOWFY_API_TOKEN on the api.')).toBeInTheDocument()
    expect(submit()).toBeEnabled()
    expect(sessionStorage.getItem(TOKEN_KEY)).toBeNull()
    expect(router.state.location.pathname).toBe('/sign-in')
  })

  it('says when the answer is not the Reflowfy API', async () => {
    const api = fakeApi({ token: 's3cret' })
    const { user } = await renderAt('/sign-in')
    await waitForSource('reflowfy-api')
    api.fail('GET', /^\/config$/, 200, { hello: 'world' })
    await user.type(field(), 's3cret')
    await user.click(submit())
    expect(await screen.findByText('Something else answered. Is this the Reflowfy API?')).toBeInTheDocument()
  })

  it('says when the API does not answer', async () => {
    const api = fakeApi({ token: 's3cret' })
    const { user } = await renderAt('/sign-in')
    await waitForSource('reflowfy-api')
    api.fetch.mockImplementation(async () => {
      throw new TypeError('Failed to fetch')
    })
    await user.type(field(), 's3cret')
    await user.click(submit())
    await waitFor(() => expect(field()).toHaveAttribute('aria-invalid', 'true'))
    expect(document.getElementById('token-hint')).not.toBeEmptyDOMElement()
  })

  it('says when the API fails without an error object', async () => {
    const api = fakeApi({ token: 's3cret' })
    const { user } = await renderAt('/sign-in')
    await waitForSource('reflowfy-api')
    api.fetch.mockImplementation(() => Promise.reject('down'))
    await user.type(field(), 's3cret')
    await user.click(submit())
    await waitFor(() => expect(field()).toHaveAttribute('aria-invalid', 'true'))
  })
})
