// Render the console as main.tsx does, on a memory router at `path`, with modules loaded fresh:
// the store is one module-level object, so each test gets its own.
import { render, screen, waitFor } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { expect, vi } from 'vitest'

export async function renderAt(path: string) {
  vi.resetModules()
  const { App, routes } = await import('../../src/App')
  const { createMemoryRouter } = await import('react-router-dom')
  const store = await import('../../src/api/store')
  const router = createMemoryRouter(routes, { initialEntries: [path] })
  const user = userEvent.setup()
  const view = render(<App router={router as never} />)
  return { ...view, router, store, user }
}

/** The page's title, as the breadcrumbs set it. */
export async function titled(title: string) {
  await waitFor(() => expect(document.title).toBe(`${title} · Reflowfy`))
}

/** Wait for the rail to say where the data comes from: this deployment, or the demo. */
export async function onSource(source: 'live' | 'mock') {
  const word = source === 'live' ? 'Live' : 'Demo'
  await waitFor(() => expect(screen.getByRole('complementary', { name: 'Main' })).toHaveTextContent(word))
}

/** The first toast's text. */
export async function toastSays(text: RegExp | string) {
  await waitFor(() => expect(screen.getByRole('status')).toHaveTextContent(text))
}
