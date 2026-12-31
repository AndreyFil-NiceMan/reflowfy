// Render the console as main.tsx does, on a memory router at `path`, with modules loaded fresh:
// the store is one module-level object, so each test gets its own.
import { render, screen, waitFor, within } from '@testing-library/react'
import userEvent, { type UserEvent } from '@testing-library/user-event'
import type { RouteObject } from 'react-router-dom'
import { expect, vi } from 'vitest'

/** The routes with every page's code there, as after a page's first moments: a click then shows the
 * page it leads to at once. How the code is fetched is tested in parts.test.ts and in the browser (loading.spec.ts). */
const fetched = (routes: RouteObject[]): Promise<RouteObject[]> =>
  Promise.all(
    routes.map(async ({ lazy, children, ...route }) => {
      const page = typeof lazy === 'function' ? await lazy() : {}
      return { ...route, ...page, ...(children && { children: await fetched(children) }) } as RouteObject
    }),
  )

export async function renderAt(path: string) {
  vi.resetModules()
  const { App, routes } = await import('../../src/App')
  const { createMemoryRouter } = await import('react-router-dom')
  const { calendar, runPanel } = await import('../../src/components/parts')
  await Promise.all([calendar.load(), runPanel.load()])
  const store = await import('../../src/api/store')
  const router = createMemoryRouter(await fetched(routes), { initialEntries: [path] })
  const user = userEvent.setup()
  const view = render(<App router={router as never} />)
  return { ...view, router, store, user }
}

/** The page's title, as the breadcrumbs set it. */
export async function titled(title: string) {
  await waitFor(() => expect(document.title).toBe(`${title} · Reflowfy`))
}

/** Wait for the rail to say where the data comes from: this deployment, or the demo. An open panel
 * hides the page behind it from screen readers. */
export async function onSource(source: 'live' | 'mock') {
  const word = source === 'live' ? 'Live' : 'Demo'
  await waitFor(() => expect(screen.getByRole('complementary', { name: 'Main', hidden: true })).toHaveTextContent(word))
}

/** The Pipelines page with every folder open: they start closed. */
export async function renderPipelines(source: 'live' | 'mock') {
  const page = await renderAt('/pipelines')
  await onSource(source)
  const all = await screen.findByRole('button', { name: 'Open all folders' })
  await waitFor(() => expect(all).toBeEnabled())
  await page.user.click(all)
  await page.user.unhover(all)
  return page
}

/** The first toast's text. */
export async function toastSays(text: RegExp | string) {
  await waitFor(() => expect(screen.getByRole('region', { name: 'Notifications' })).toHaveTextContent(text))
}

/** Choose `option` (its label) in a list, one with a search box or without. */
export async function pick(user: UserEvent, list: HTMLElement, option: RegExp | string) {
  await user.click(list)
  await user.click(await screen.findByRole('option', { name: option }))
}

/** Tick `choices` in the filter a column's name opens, and close it. */
export async function filterBy(user: UserEvent, column: string, ...choices: (RegExp | string)[]) {
  const menu = await openFilter(user, column)
  for (const choice of choices) await user.click(within(menu).getByRole(column === 'Started' ? 'button' : 'checkbox', { name: choice }))
  await user.keyboard('{Escape}')
  await waitFor(() => expect(menu).not.toBeInTheDocument())
}

export async function openFilter(user: UserEvent, column: string) {
  const name = new RegExp(`^Filter by ${column}( \\(on\\))?$`, 'i')
  await user.click(screen.getByRole('button', { name }))
  return screen.findByRole('dialog', { name })
}

/** Close every toast. Their buttons show once the pointer is over them. */
export async function closeToasts(user: UserEvent) {
  const region = screen.getByRole('region', { name: 'Notifications' })
  await user.hover(within(region).getAllByRole('dialog', { hidden: true })[0])
  for (const b of await within(region).findAllByRole('button', { name: 'Dismiss' })) await user.click(b)
  await waitFor(() => expect(region).toBeEmptyDOMElement())
}
