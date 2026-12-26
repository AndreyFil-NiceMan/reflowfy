import react from '@vitejs/plugin-react'
import tailwindcss from '@tailwindcss/vite'
import { fileURLToPath } from 'node:url'
import { defineConfig } from 'vite'

// `npm run dev` / `preview` talk to a local API (reflowfy run, or the e2e stack on 8003): every
// route the console calls is proxied, so the page stays same-origin as it is when the API serves
// it. REFLOWFY_API_URL=none proxies nothing, which puts the console on its demo data (the
// browser tests' demo server).
const API = process.env.REFLOWFY_API_URL ?? 'http://localhost:8003'
const ROUTES = ['/config', '/pipelines', '/executions', '/events', '/schedules', '/dlq', '/archive', '/stats', '/system', '/analytics', '/archaeologist']
const proxy = API === 'none' ? undefined : Object.fromEntries(ROUTES.map((r) => [r, { target: API, changeOrigin: true }]))

// https://vite.dev/config/
export default defineConfig({
  base: './',
  plugins: [react(), tailwindcss()],
  resolve: { alias: { '@': fileURLToPath(new URL('./src', import.meta.url)) } },
  // The browser tests' coverage build: its own folder, not minified, source maps inside,
  // the libraries in a file apart (their coverage is not kept).
  build: process.env.E2E_COVERAGE ? { outDir: 'dist-coverage', minify: false, sourcemap: 'inline', rolldownOptions: { output: { codeSplitting: { groups: [{ name: 'vendor', test: /node_modules/ }] } } } } : {},
  server: { proxy },
  preview: { proxy },
})
