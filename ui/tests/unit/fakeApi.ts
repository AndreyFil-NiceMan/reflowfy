// The fake deployment (tests/fake/api.ts) as this test's `fetch`.
import { vi } from 'vitest'
import { deployment, type FakeApi as Deployment } from '../fake/api'

export * from '../fake/api'

export interface FakeApi extends Deployment {
  fetch: ReturnType<typeof vi.fn>
}

/** Install a fake API as `fetch`. `token`: the API wants this bearer token (else no auth). */
export function fakeApi(opts: Parameters<typeof deployment>[0] = {}): FakeApi {
  const api = deployment(opts)
  const fetch = vi.fn(api.answer)
  vi.stubGlobal('fetch', fetch)
  return Object.assign(api, { fetch })
}

/** `fetch` for a page with no API behind it: the static mock. */
export function noApi() {
  const f = vi.fn(async () => new Response('<!doctype html>', { status: 200, headers: { 'content-type': 'text/html' } }))
  vi.stubGlobal('fetch', f)
  return f
}
