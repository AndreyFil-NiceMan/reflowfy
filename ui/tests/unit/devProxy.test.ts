import { globSync, readFileSync } from 'node:fs'
import { join } from 'node:path'
import { loadConfigFromFile } from 'vite'
import { expect, it, vi } from 'vitest'

const ui = join(import.meta.dirname, '../..')

it('passes every route the console calls on to the API', async () => {
  vi.stubEnv('REFLOWFY_API_URL', 'http://api:8001')
  const loaded = await loadConfigFromFile({ command: 'serve', mode: 'development' }, join(ui, 'vite.config.ts'), ui)
  // `call('GET /stats/errors', …)` and `api('/config')`. Not schema.ts: it lists every route.
  const code = globSync('src/api/*.ts', { cwd: ui }).filter((f) => !f.endsWith('schema.ts')).map((f) => readFileSync(join(ui, f), 'utf8')).join('\n')
  const called = [...code.matchAll(/'(?:(?:GET|POST|PATCH|DELETE) )?(\/[a-z]+)/g)].map((m) => m[1])
  expect(called).toEqual(expect.arrayContaining(['/config', '/events', '/executions', '/pipelines', '/archaeologist']))
  expect(Object.keys(loaded!.config.server!.proxy!)).toEqual(expect.arrayContaining([...new Set(called)]))
  expect(loaded!.config.preview!.proxy).toEqual(loaded!.config.server!.proxy)
})
