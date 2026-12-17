import react from '@vitejs/plugin-react'
import { defineConfig } from 'vite'

// `npm run dev` talks to a local API (reflowfy run, or the e2e stack on 8003): every route the
// console calls is proxied, so the page stays same-origin as it is when the API serves it.
const API = process.env.REFLOWFY_API_URL ?? 'http://localhost:8003'
const ROUTES = ['/config', '/pipelines', '/executions', '/schedules', '/dlq', '/archive', '/stats']

// https://vite.dev/config/
export default defineConfig({
  base: './',
  plugins: [react()],
  server: {
    proxy: Object.fromEntries(ROUTES.map((r) => [r, { target: API, changeOrigin: true }])),
  },
})
