// What the browser tests ran of src/. With E2E_COVERAGE=1 every page's JavaScript coverage is kept
// while the tests run (fixtures.ts), and added up at the end, back on the source files (the
// coverage build carries its source maps, vite.config.ts).
import { mergeProcessCovs } from '@bcoe/v8-coverage'
import type { Page } from '@playwright/test'
import MCR from 'monocart-coverage-reports'
import { fileURLToPath } from 'node:url'

export const COVERAGE = Boolean(process.env.E2E_COVERAGE)

/** Below these the run fails: the whole console, by the demo and api projects together. */
const LEAST = { statements: 98, branches: 97, functions: 98, lines: 98 }

/** The console's own code, a file for each part of it: the libraries are in one apart. */
const isConsole = (e: { url: string }) => /\/assets\/(?!vendor-)[^/]*\.js$/.test(e.url)

type Entries = Awaited<ReturnType<Page['coverage']['stopJSCoverage']>>
/** What the pages of one worker ran so far. */
export interface Ran {
  entries: Entries
}

/** `before` and what one more page ran, as one count for each file of the console. Every test's
 * server has a port of its own, so a file goes by its path. */
export function added(before: Entries, page: Entries): Entries {
  const all = [...before, ...page.filter(isConsole).map((e) => ({ ...e, url: new URL(e.url).pathname.replace(/^\/ui/, '') }))]
  const sources = new Map(all.map((e) => [e.url, e.source]))
  return mergeProcessCovs([{ result: all }]).result.map((e) => ({ ...e, source: sources.get(e.url) })) as Entries
}

export const report = () =>
  MCR({
    name: 'Reflowfy console, browser tests',
    // Two runs at once each keep their own.
    outputDir: process.env.E2E_COVERAGE_DIR ?? fileURLToPath(new URL('../../coverage-e2e', import.meta.url)),
    reports: ['v8', 'json-summary', 'text-summary', ['json', { file: 'coverage.json' }], ['console-details', { maxCols: 160 }]],
    entryFilter: isConsole,
    sourceFilter: (path) => /(^|\/)src\/.*\.tsx?$/.test(path) && !path.includes('node_modules'),
    sourcePath: (path) => path.replace(/^.*?src\//, 'src/'),
    onEnd: (results) => {
      // A run of some files says nothing about the whole.
      if (!results || process.env.E2E_COVERAGE === 'part') return
      const summary = results.summary as unknown as Record<string, { pct: number | '' }>
      const low = Object.entries(LEAST).filter(([kind, least]) => Number(summary[kind].pct) < least)
      if (low.length) throw new Error(`browser test coverage: ${low.map(([kind, least]) => `${kind} ${summary[kind].pct}% is under ${least}%`).join(', ')}`)
    },
  })

export function setup() {
  report().cleanCache()
}

export default async function teardown() {
  if (COVERAGE) await report().generate()
}
