import { defineConfig, devices } from '@playwright/test'

// Browser tests of the built console (`npm run build` first; `npm run test:e2e` does both).
// - api: each test has a deployment of its own (tests/fake/api.ts, answering as the API does, over
//   HTTP): what the console shows of any answer, what it sends, and what it says when refused.
// - demo: `vite preview` with no API behind it, so the console runs on its demo data. Every page
//   and action, in a real browser, with nothing else running.
// - live: `vite preview` proxied to a real API (REFLOWFY_API_URL, default the e2e stack on :8003,
//   `./scripts/e2e_dev.sh up`). Runs real pipelines of tests/e2e/test_pipelines; skips when no API
//   answers. REFLOWFY_API_TOKEN is the token to sign in with when the API needs one.
const API = process.env.REFLOWFY_API_URL ?? 'http://localhost:8003'

export default defineConfig({
  testDir: 'tests/e2e',
  timeout: 60_000,
  expect: { timeout: 10_000 },
  fullyParallel: true,
  forbidOnly: Boolean(process.env.CI),
  // Playwright's own choice is half of them.
  workers: process.env.CI ? '100%' : undefined,
  retries: process.env.CI ? 1 : 0,
  reporter: process.env.CI ? [['list'], ['html', { open: 'never' }]] : 'list',
  use: {
    trace: 'off',
    screenshot: 'only-on-failure',
  },
  // E2E_COVERAGE=1 (npm run test:e2e:cov): what the tests ran of src/ (tests/e2e/coverage.ts).
  globalSetup: './tests/e2e/coverage-setup.ts',
  globalTeardown: './tests/e2e/coverage.ts',
  projects: [
    { name: 'api', testMatch: /api\/.*\.spec\.ts/, use: { ...devices['Desktop Chrome'] } },
    { name: 'demo', testMatch: /demo\/.*\.spec\.ts/, use: { ...devices['Desktop Chrome'], baseURL: 'http://localhost:4173' } },
    { name: 'live', testMatch: /live\/.*\.spec\.ts/, fullyParallel: false, use: { ...devices['Desktop Chrome'], baseURL: 'http://localhost:4174' } },
  ],
  webServer: [
    {
      command: 'npx vite preview --port 4173 --strictPort --bypass-lock',
      env: { REFLOWFY_API_URL: 'none' },
      url: 'http://localhost:4173',
      reuseExistingServer: !process.env.CI,
    },
    {
      command: 'npx vite preview --port 4174 --strictPort --bypass-lock',
      env: { REFLOWFY_API_URL: API },
      url: 'http://localhost:4174',
      reuseExistingServer: !process.env.CI,
    },
  ],
})
