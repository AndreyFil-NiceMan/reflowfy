// The console as a deployment serves it: the build at /ui with the API's own headers, and every
// other path answered by the fake deployment (tests/fake/api.ts) over real HTTP. One per test, on a
// port of its own, so a test can change the deployment under the page and break any route of it.
import { createReadStream, existsSync, readFileSync, statSync } from 'node:fs'
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http'
import type { AddressInfo } from 'node:net'
import { extname, join, normalize } from 'node:path'
import { fileURLToPath } from 'node:url'
import type { FakeApi } from '../fake/api'

const here = (path: string) => fileURLToPath(new URL(path, import.meta.url))
export const DIST = here(process.env.E2E_COVERAGE ? '../../dist-coverage' : '../../dist')

const TYPES: Record<string, string> = {
  '.html': 'text/html', '.js': 'text/javascript', '.css': 'text/css', '.svg': 'image/svg+xml', '.png': 'image/png', '.woff2': 'font/woff2',
}
// The policy reflowfy/api/ui.py sends, read from there so the two cannot differ.
const python = readFileSync(here('../../../reflowfy/api/ui.py'), 'utf8')
const policy = /"Content-Security-Policy": \(([\s\S]*?)\)/.exec(python)
if (!policy) throw new Error('no Content-Security-Policy found in reflowfy/api/ui.py')
const CSP = [...policy[1].matchAll(/"([^"]*)"/g)].map((m) => m[1]).join('')

/** The ports of the servers a test took away, at any time. */
export const takenAway = new Set<string>()

export interface Served {
  /** Where the console is: `http://127.0.0.1:<port>/ui/`. */
  url: string
  /** Stop answering at all, as a deployment that went away: open connections are cut. */
  down(): Promise<void>
  /** Answer again, on the same port. */
  up(): Promise<void>
  /** Hold every answer to `method path` until the function it returns is called. */
  hold(method: string, route: RegExp): () => void
}

function file(path: string, res: ServerResponse) {
  const name = normalize(path.replace(/^\/ui\/?/, '')).replace(/^(\.\.[/\\])+/, '')
  const at = join(DIST, name === '.' || name === '' ? 'index.html' : name)
  if (!at.startsWith(DIST) || !existsSync(at) || !statSync(at).isFile()) return void res.writeHead(404).end()
  res.writeHead(200, { 'content-type': TYPES[extname(at)] ?? 'application/octet-stream', 'content-security-policy': CSP, 'cache-control': 'no-cache' })
  createReadStream(at).pipe(res)
}

async function read(req: IncomingMessage): Promise<string | undefined> {
  const chunks: Buffer[] = []
  for await (const c of req) chunks.push(c as Buffer)
  return chunks.length ? Buffer.concat(chunks).toString('utf8') : undefined
}

export async function serve(api: FakeApi): Promise<Served> {
  const held: { method: string; route: RegExp; released: Promise<void> }[] = []

  async function answer(req: IncomingMessage, res: ServerResponse) {
    const path = new URL(req.url!, 'http://console.test').pathname
    if (path === '/ui' || path.startsWith('/ui/')) return file(path, res)
    const gone = new AbortController()
    res.on('close', () => gone.abort())
    const body = await read(req)
    const from = await api.answer(req.url!, { method: req.method, headers: req.headers as Record<string, string>, body, signal: gone.signal })
    for (const h of held.filter((x) => x.method === req.method && x.route.test(path))) await h.released
    if (res.destroyed) return
    res.writeHead(from.status, Object.fromEntries(from.headers))
    res.flushHeaders()
    if (!from.body) return void res.end()
    const reader = from.body.getReader()
    try {
      for (;;) {
        const { done, value } = await reader.read()
        if (done) break
        res.write(value)
      }
    } catch {
      // The page left an open stream.
    }
    res.end()
  }

  const server = createServer((req, res) => {
    answer(req, res).catch((e: unknown) => {
      console.error('the fake deployment failed on', req.method, req.url, e)
      if (!res.headersSent) res.writeHead(500)
      res.end()
    })
  })
  const listen = (port: number) => new Promise<void>((done, failed) => server.once('error', failed).listen(port, '127.0.0.1', () => done()))
  await listen(0)
  const { port } = server.address() as AddressInfo
  return {
    url: `http://127.0.0.1:${port}/ui/`,
    down: () =>
      new Promise<void>((done) => {
        if (!server.listening) return done()
        takenAway.add(String(port))
        server.close(() => done())
        server.closeAllConnections()
      }),
    up: () => listen(port),
    hold(method, route) {
      let release = () => {}
      const h = { method, route, released: new Promise<void>((r) => (release = r)) }
      held.push(h)
      return () => {
        held.splice(held.indexOf(h), 1)
        release()
      }
    },
  }
}
