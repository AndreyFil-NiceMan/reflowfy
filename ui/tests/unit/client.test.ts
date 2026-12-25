import { afterEach, describe, expect, it, vi } from 'vitest'
import { ApiError, TOKEN_KEY, api, isConfig, path, serverNow } from '../../src/api/client'

function answer(status: number, body: string | object | null, contentType = 'application/json') {
  const f = vi.fn(async (_url: string, _init?: RequestInit) =>
    new Response(body === null ? '' : typeof body === 'string' ? body : JSON.stringify(body), { status, headers: { 'content-type': contentType } }),
  )
  vi.stubGlobal('fetch', f)
  return f
}

afterEach(() => vi.unstubAllGlobals())

describe('path', () => {
  it('fills each name, percent-encoded', () => {
    expect(path('/executions/{id}/stats', { id: 'a/b c' })).toBe('/executions/a%2Fb%20c/stats')
    expect(path('/schedules/{p}/{s}/pause', { p: 'orders', s: 'nightly' })).toBe('/schedules/orders/nightly/pause')
  })

  it('leaves a name with no value empty', () => {
    expect(path('/x/{missing}', {})).toBe('/x/')
  })
})

describe('api', () => {
  it('sends the stored token, the query without the values that are not set, and a JSON body', async () => {
    sessionStorage.setItem(TOKEN_KEY, 'tok')
    const f = answer(200, { ok: true })

    const body = await api<{ ok: boolean }>('/executions', {
      method: 'POST',
      query: { limit: 5, state: 'failed', empty: '', none: null, missing: undefined },
      body: { a: 1 },
    })

    expect(body).toEqual({ ok: true })
    const [url, init] = f.mock.calls[0]
    expect(url).toBe('/executions?limit=5&state=failed&empty=')
    expect(init?.method).toBe('POST')
    expect(init?.credentials).toBe('omit')
    expect(init?.headers).toMatchObject({ Authorization: 'Bearer tok', 'Content-Type': 'application/json' })
    expect(init?.body).toBe('{"a":1}')
  })

  it('sends no token, no content type and no body when there are none', async () => {
    const f = answer(200, null)
    expect(await api('/config')).toBeNull()
    const init = f.mock.calls[0][1]
    expect(init?.method).toBe('GET')
    expect(init?.headers).toEqual({ Accept: 'application/json' })
    expect(init?.body).toBeUndefined()
  })

  it('uses the token it is given over the stored one', async () => {
    sessionStorage.setItem(TOKEN_KEY, 'old')
    const f = answer(200, {})
    await api('/config', { token: 'new' })
    expect(f.mock.calls[0][1]?.headers).toMatchObject({ Authorization: 'Bearer new' })
  })

  it('reads a body that is not JSON as nothing', async () => {
    answer(200, '<html>', 'text/html')
    expect(await api('/config')).toBeNull()
  })

  it.each([
    [404, { detail: 'Execution not found' }, 'Execution not found'],
    [422, { detail: [{ loc: ['query', 'state'], msg: 'Unknown state' }] }, 'state: Unknown state'],
    [422, { detail: [{ loc: ['body'], msg: 'Field required' }] }, 'Field required'],
    [422, { detail: [{}] }, 'Invalid request'],
    [422, { detail: [{ loc: ['body', 'x'] }] }, 'x: invalid'],
    [502, { error: 'Executions are unavailable' }, 'Executions are unavailable'],
    [502, null, 'The manager is unavailable'],
    [500, 'oops', 'HTTP 500'],
    [400, { detail: [] }, 'HTTP 400'],
  ])('turns HTTP %i into an ApiError with the server message', async (status, body, message) => {
    answer(status, body)
    const err = await api('/x').catch((e: unknown) => e)
    expect(err).toBeInstanceOf(ApiError)
    expect(err).toMatchObject({ status, message })
  })

  it('does not say what became of a request that got no answer', async () => {
    vi.stubGlobal('fetch', vi.fn(async () => Promise.reject(new TypeError('Failed to fetch'))))
    await expect(api('/x')).rejects.toMatchObject({ status: 0, message: 'The API did not answer.' })
    const unknown = { status: 0, message: expect.stringContaining('not known whether this was done') as string }
    await expect(api('/x', { method: 'POST' })).rejects.toMatchObject(unknown)
    // A search is a POST that changes nothing.
    await expect(api('/x', { method: 'POST', reads: true })).rejects.toMatchObject({ status: 0, message: 'The API did not answer.' })
    // The run had started; its answer was cut off.
    const cut = new Response(new ReadableStream({ start: (to) => to.error(new TypeError('network error')) }), { status: 202 })
    vi.stubGlobal('fetch', vi.fn(async () => cut))
    await expect(api('/x', { method: 'POST' })).rejects.toMatchObject(unknown)
  })

  it('drops a refused token and goes back to sign-in, once', async () => {
    sessionStorage.setItem(TOKEN_KEY, 'revoked')
    answer(401, { detail: 'Not authenticated' })
    location.hash = '#/executions?state=failed'

    await expect(api('/executions')).rejects.toMatchObject({ status: 401 })

    expect(sessionStorage.getItem(TOKEN_KEY)).toBeNull()
    expect(location.hash).toBe('#/sign-in?to=%2Fexecutions%3Fstate%3Dfailed')
    location.hash = '#/sign-in?next=x'
    await expect(api('/executions')).rejects.toMatchObject({ status: 401 })
    expect(location.hash).toBe('#/sign-in?next=x')
  })

  it('goes to sign-in in place of the page, so Back does not return to it', async () => {
    sessionStorage.setItem(TOKEN_KEY, 'revoked')
    answer(401, { detail: 'Not authenticated' })
    location.hash = '#/pipelines'
    const entries = history.length
    await expect(api('/executions')).rejects.toMatchObject({ status: 401 })
    expect(location.hash).toBe('#/sign-in?to=%2Fpipelines')
    expect(history.length).toBe(entries)
  })

  it.each([[null], ['old']])('keeps a token stored since the refused request was sent (with %s)', async (sent) => {
    if (sent) sessionStorage.setItem(TOKEN_KEY, sent)
    location.hash = '#/pipelines'
    const f = answer(401, { detail: 'Not authenticated' })
    const late = api('/executions')
    expect(f).toHaveBeenCalled()
    sessionStorage.setItem(TOKEN_KEY, 'good')
    await expect(late).rejects.toMatchObject({ status: 401 })
    expect(sessionStorage.getItem(TOKEN_KEY)).toBe('good')
    expect(location.hash).toBe('#/pipelines')
  })

  it('keeps the stored token when sign-in checks another one', async () => {
    sessionStorage.setItem(TOKEN_KEY, 'kept')
    answer(401, { detail: 'Not authenticated' })
    await expect(api('/config', { token: 'wrong' })).rejects.toMatchObject({ status: 401 })
    expect(sessionStorage.getItem(TOKEN_KEY)).toBe('kept')
  })
})

describe('serverNow', () => {
  const says = async (offset: number) => {
    const date = new Date(Date.now() + offset).toUTCString()
    vi.stubGlobal('fetch', vi.fn(async () => new Response('{}', { headers: { date } })))
    await api('/config')
    return serverNow() - Date.now()
  }

  it('is the time the answers name, and this computer\'s while they agree', async () => {
    expect(Math.abs(await says(0))).toBeLessThanOrEqual(1000)
    expect(Math.abs((await says(180_000)) - 180_000)).toBeLessThanOrEqual(1000)
    expect(Math.abs((await says(-300_000)) + 300_000)).toBeLessThanOrEqual(1000)
    await says(0)
    answer(200, {}) // no Date: nothing new is known
    await api('/config')
    expect(Math.abs(serverNow() - Date.now())).toBeLessThanOrEqual(1000)
  })
})

describe('isConfig', () => {
  it('is the API only when version and auth are there', () => {
    expect(isConfig({ version: '1.0', auth: false, kibana_url: null })).toBe(true)
    expect(isConfig({ version: '1.0' })).toBe(false)
    expect(isConfig({ auth: true })).toBe(false)
    expect(isConfig(null)).toBe(false)
    expect(isConfig('<html>')).toBe(false)
  })
})
