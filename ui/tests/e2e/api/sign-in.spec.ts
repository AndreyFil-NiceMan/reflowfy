import type { Page } from '@playwright/test'
import { expect, open, test, titled } from '../fixtures'

const REFUSED = 'The API refused this token. Check REFLOWFY_API_TOKEN on the api.'
const tokenField = (page: Page) => page.getByRole('textbox', { name: 'API token' })
const submit = (page: Page) => page.getByRole('button', { name: 'Sign in' })
const rail = (page: Page) => page.getByRole('complementary', { name: 'Main' })
const kept = (page: Page) => page.evaluate(() => sessionStorage.getItem('reflowfy.token'))

async function signIn(page: Page, token: string) {
  await tokenField(page).fill(token)
  await submit(page).click()
}

test.describe('an API with a token', () => {
  test.use({ token: 'secret' })

  test('asks for it once, then opens the page the reader was going to', async ({ page, api, server }) => {
    await open(page, '/executions?state=failed', server)
    await expect(page.getByRole('heading', { name: 'Sign in' })).toBeVisible()
    await expect(page).toHaveURL(/#\/sign-in\?to=%2Fexecutions%3Fstate%3Dfailed$/)
    await expect(tokenField(page)).toBeFocused()

    await tokenField(page).fill('secret')
    await page.keyboard.press('Enter')
    await titled(page, 'Executions')
    await expect(page).toHaveURL(/#\/executions\?state=failed$/)
    await expect(page.getByRole('table')).toContainText('orders_sync')
    expect(await kept(page)).toBe('secret')
    // Every request since carries it, the live stream too.
    await expect.poll(() => api.sent('GET', /^\/events$/).at(-1)?.auth).toBe('Bearer secret')
    expect(api.sent('GET', /^\/executions$/).at(-1)?.auth).toBe('Bearer secret')
  })

  test('is asked nothing while nobody is signed in', async ({ page, api, server }) => {
    await page.clock.install()
    await open(page, '/dlq', server)
    await expect(submit(page)).toBeVisible()
    const before = api.calls.length
    await page.clock.runFor(20_000)
    expect(api.calls).toHaveLength(before)
    expect(api.calls.every((c) => c.auth === null)).toBe(true)
  })

  test('leaves no sign-in page behind for Back', async ({ page, server }) => {
    await open(page, '/schedules', server)
    await expect(submit(page)).toBeVisible()
    const pages = await page.evaluate(() => history.length)
    await signIn(page, 'secret')
    await titled(page, 'Schedules')
    // In its place, not after it.
    expect(await page.evaluate(() => history.length)).toBe(pages)
    await rail(page).getByRole('link', { name: /^DLQ/ }).click()
    await titled(page, 'DLQ')
    await page.goBack()
    await titled(page, 'Schedules')
  })

  test('refuses a wrong token, keeps none, and takes the right one after it', async ({ page, server }) => {
    await open(page, '/', server)
    await signIn(page, 'wrong')
    await expect(page.getByText(REFUSED)).toBeVisible()
    await expect(tokenField(page)).toHaveAccessibleDescription(REFUSED)
    await expect(tokenField(page)).toHaveAttribute('aria-invalid', 'true')
    await expect(page).toHaveURL(/#\/sign-in/)
    expect(await kept(page)).toBeNull()

    await tokenField(page).fill('  secret ')
    await expect(page.getByText(REFUSED)).toBeHidden()
    await expect(tokenField(page)).toHaveAccessibleDescription(/Kept in this tab only/)
    await submit(page).click()
    await titled(page, 'Overview')
    expect(await kept(page)).toBe('secret')
  })

  test('is sent no empty token, nor one that no header can hold', async ({ page, api, server }) => {
    await open(page, '/', server)
    await expect(submit(page)).toBeVisible()
    const before = api.calls.length
    await signIn(page, '   ')
    await expect(page.getByText('Enter the API token. Ask whoever deployed Reflowfy')).toBeVisible()
    await signIn(page, 'סוד')
    await expect(page.getByText(REFUSED)).toBeVisible()
    expect(api.calls).toHaveLength(before)
  })

  test('has its token shown and hidden again', async ({ page, server }) => {
    await open(page, '/', server)
    await tokenField(page).fill('secret')
    await expect(tokenField(page)).toHaveAttribute('type', 'password')
    await page.getByRole('button', { name: 'Show token' }).click()
    await expect(tokenField(page)).toHaveAttribute('type', 'text')
    await page.getByRole('button', { name: 'Hide token' }).click()
    await expect(tokenField(page)).toHaveAttribute('type', 'password')
  })

  test('is asked once however often the button is pressed', async ({ page, api, server }) => {
    await open(page, '/', server)
    await expect(submit(page)).toBeVisible()
    const before = api.sent('GET', /^\/config$/).length
    const release = server.hold('GET', /^\/config$/)
    await signIn(page, 'secret')
    await expect(page.getByRole('button', { name: 'Checking…' })).toBeDisabled()
    expect(api.sent('GET', /^\/config$/)).toHaveLength(before + 1)
    release()
    await titled(page, 'Overview')
  })

  test('keeps the reader signed in over a reload, in that tab only', async ({ page, context, server }) => {
    await open(page, '/dlq', server)
    await signIn(page, 'secret')
    await titled(page, 'DLQ')
    await page.reload()
    await titled(page, 'DLQ')
    await expect(rail(page)).toContainText('reflowfy-api 9.9.9')

    const other = await context.newPage()
    await open(other, '/dlq', server)
    await expect(submit(other)).toBeVisible()
  })

  test('lets the reader in although its settings could not be read again', async ({ page, server }) => {
    let asked = 0
    // Without a token, then the check of the one typed; the third is the console's own.
    await page.route('**/config', (route) => (++asked < 3 ? route.continue() : route.abort()))
    await open(page, '/executions', server)
    await signIn(page, 'secret')
    await titled(page, 'Executions')
    await expect(page.getByRole('table')).toContainText('orders_sync')
    await expect.poll(() => asked).toBe(3)
  })

  test('asks again when the token is changed in the middle of a session, and goes on where it was', async ({ page, api, server }) => {
    // Polled, so that the next question comes by itself.
    api.streams = null
    await open(page, '/schedules', server)
    await signIn(page, 'secret')
    await titled(page, 'Schedules')

    api.token = 'rotated'
    await expect(page.getByRole('heading', { name: 'Sign in' })).toBeVisible()
    await expect(page).toHaveURL(/#\/sign-in\?to=%2Fschedules$/)
    expect(await kept(page)).toBeNull()

    await signIn(page, 'rotated')
    await titled(page, 'Schedules')
    await expect(page.getByRole('main')).toContainText('nightly')
  })

  test('is left alone after signing out, and Back shows nothing it said before', async ({ page, api, server }) => {
    await page.clock.install()
    await open(page, '/schedules', server)
    await signIn(page, 'secret')
    await titled(page, 'Schedules')
    await expect.poll(() => api.streams!.length).toBe(1)

    await rail(page).getByRole('link', { name: 'Sign out' }).click()
    await expect(submit(page)).toBeVisible()
    // It knows by now which API this is.
    await expect(page.getByText('reflowfy-api 9.9.9')).toBeVisible()
    expect(await kept(page)).toBeNull()
    await expect.poll(() => api.streams![0].open).toBe(false)
    const before = api.calls.length
    await page.clock.runFor(20_000)
    expect(api.calls).toHaveLength(before)

    await page.goBack()
    await expect(submit(page)).toBeVisible()
    await expect(page).toHaveURL(/#\/sign-in\?to=%2Fschedules$/)
    await expect(page.getByText('nightly')).toBeHidden()
  })

  test('that does not answer the check is not taken for one that refused', async ({ page, server }) => {
    await open(page, '/', server)
    await expect(submit(page)).toBeVisible()
    await server.down()
    await signIn(page, 'secret')
    await expect(page.getByText('The API did not answer.')).toBeVisible()
    await expect(submit(page)).toBeEnabled()
    await server.up()
    await submit(page).click()
    await titled(page, 'Overview')
  })

  test('is told apart from something else that answers in its place', async ({ page, api, server }) => {
    await open(page, '/', server)
    await expect(submit(page)).toBeVisible()
    api.fail('GET', /^\/config$/, 200, { hello: 'a proxy' })
    await signIn(page, 'secret')
    await expect(page.getByText('Something else answered. Is this the Reflowfy API?')).toBeVisible()
    expect(await kept(page)).toBeNull()
  })

  for (const to of ['//evil.example', '/sign-in', 'https://evil.example']) {
    test(`a link that would lead to ${to} after signing in leads to the overview`, async ({ page, server }) => {
      await open(page, `/sign-in?to=${encodeURIComponent(to)}`, server)
      await signIn(page, 'secret')
      await titled(page, 'Overview')
      expect(page.url()).toBe(`${server.url}#/`)
    })
  }
})

test('an API without a token offers no way out, and its sign-in page stops nothing', async ({ page, api, server }) => {
  await open(page, '/', server)
  await expect(rail(page)).toContainText('Live')
  await expect(rail(page).getByRole('link', { name: 'Settings' })).toBeVisible()
  await expect(rail(page).getByRole('link', { name: 'Sign out' })).toBeHidden()

  await open(page, '/sign-in', server)
  await signIn(page, 'anything')
  await titled(page, 'Overview')
  await expect.poll(() => api.sent('GET', /^\/executions$/).at(-1)?.auth).toBe('Bearer anything')
})
