// What a page ran of the console's own code, while E2E_COVERAGE is set.
import { mergeProcessCovs } from '@bcoe/v8-coverage'
import type { Page } from '@playwright/test'
import { readFileSync } from 'node:fs'
import { isConsole } from './coverage'
import { DIST } from './server'

type Entries = Awaited<ReturnType<Page['coverage']['stopJSCoverage']>>
/** What the pages of one worker ran so far. */
export interface Ran {
  entries: Entries
}

/** Count what `page` runs, until the function it returns is called: that gives the count. Not
 * Playwright's `page.coverage`, which has the browser send the text of every script, libraries
 * included, at the end of every test: a third of a test's time. The text is the build's own files. */
export async function counting(page: Page): Promise<() => Promise<Entries>> {
  const browser = await page.context().newCDPSession(page)
  // Without the debugger, V8 counts whole functions only in a page loaded again: every branch of one
  // that was called would read as run.
  await browser.send('Debugger.enable')
  await browser.send('Debugger.setSkipAllPauses', { skip: true })
  await browser.send('Profiler.enable')
  await browser.send('Profiler.startPreciseCoverage', { callCount: true, detailed: true })
  return async () => (await browser.send('Profiler.takePreciseCoverage')).result.filter(isConsole)
}

/** A file of the build and its source map: read here, as the browser would send both in every test. */
const files = new Map<string, { source: string; sourceMap: unknown }>()
function file(path: string) {
  if (!files.has(path)) files.set(path, { source: readFileSync(DIST + path, 'utf8'), sourceMap: JSON.parse(readFileSync(`${DIST}${path}.map`, 'utf8')) })
  return files.get(path)!
}

/** `before` and what one more page ran, as one count for each file of the console. Every test's
 * server has a port of its own, so a file goes by its path. */
export function added(before: Entries, page: Entries): Entries {
  const all = [...before, ...page.map((e) => ({ ...e, url: new URL(e.url).pathname.replace(/^\/ui/, '') }))]
  return mergeProcessCovs([{ result: all }]).result.map((e) => ({ ...e, ...file(e.url) })) as Entries
}
