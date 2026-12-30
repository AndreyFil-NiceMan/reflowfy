// What the browser tests ran of src/. With E2E_COVERAGE=1 every page's JavaScript coverage is kept
// while the tests run (counting.ts), and added up at the end, back on the source files (the
// coverage build carries its source maps, vite.config.ts).
import MCR from 'monocart-coverage-reports'
import { fileURLToPath } from 'node:url'

export const COVERAGE = Boolean(process.env.E2E_COVERAGE)

/** Below these the run fails: the whole console, by the demo and api projects together. */
const LEAST = { statements: 98, branches: 97, functions: 98, lines: 98 }

/** The console's own code, a file for each part of it: the libraries and the
 * bundler's few lines are in others. */
export const isConsole = (e: { url: string }) => /\/assets\/(?!vendor-|rolldown-runtime-)[^/]*\.js$/.test(e.url)

/** A run of some tests (`--shard`, or a file): it says nothing about the whole, but keeps what
 * coverage-merge.ts adds up. */
const PART = process.env.E2E_COVERAGE === 'part'

/** Of this run, or of the parts in the folders `inputDir`: those are the whole, with its limits. */
export const report = (inputDir?: string[]) => {
  const part = PART && !inputDir
  return MCR({
    name: 'Reflowfy console, browser tests',
    // Two runs at once each keep their own.
    outputDir: process.env.E2E_COVERAGE_DIR ?? fileURLToPath(new URL('../../coverage-e2e', import.meta.url)),
    inputDir,
    reports: part ? ['raw'] : ['v8', 'json-summary', 'text-summary', ['json', { file: 'coverage.json' }], ['console-details', { maxCols: 160 }]],
    entryFilter: isConsole,
    sourceFilter: (path) => /(^|\/)src\/.*\.tsx?$/.test(path) && !path.includes('node_modules'),
    sourcePath: (path) => path.replace(/^.*?src\//, 'src/'),
    onEnd: (results) => {
      if (!results || part) return
      const summary = results.summary as unknown as Record<string, { pct: number | '' }>
      const low = Object.entries(LEAST).filter(([kind, least]) => Number(summary[kind].pct) < least)
      if (low.length) throw new Error(`browser test coverage: ${low.map(([kind, least]) => `${kind} ${summary[kind].pct}% is under ${least}%`).join(', ')}`)
    },
  })
}

export function setup() {
  report().cleanCache()
}

export default async function teardown() {
  if (COVERAGE) await report().generate()
}
