// What the browser tests ran of src/. With E2E_COVERAGE=1 every page's JavaScript coverage is kept
// while the tests run (fixtures.ts), and added up at the end, back on the source files (the
// coverage build carries its source maps, vite.config.ts).
import MCR from 'monocart-coverage-reports'
import { fileURLToPath } from 'node:url'

export const COVERAGE = Boolean(process.env.E2E_COVERAGE)

/** Below these the run fails: the whole console, by the demo and api projects together. */
const LEAST = { statements: 0, branches: 0, functions: 0, lines: 0 }

export const report = () =>
  MCR({
    name: 'Reflowfy console, browser tests',
    // Two runs at once each keep their own.
    outputDir: process.env.E2E_COVERAGE_DIR ?? fileURLToPath(new URL('../../coverage-e2e', import.meta.url)),
    reports: ['v8', 'json-summary', 'text-summary', ['json', { file: 'coverage.json' }], ['console-details', { maxCols: 160 }]],
    entryFilter: (e) => /\/assets\/.*\.js$/.test(e.url),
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
