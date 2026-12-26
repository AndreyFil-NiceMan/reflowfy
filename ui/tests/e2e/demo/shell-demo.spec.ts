import type { Page } from '@playwright/test'
import { expect, open, test, titled } from '../fixtures'

const rail = (page: Page) => page.getByRole('complementary', { name: 'Main' })
const main = (page: Page) => page.evaluate(() => document.documentElement.style.getPropertyValue('--main'))
const code = (page: Page) => page.getByRole('textbox', { name: 'Color code' })
const area = (page: Page) => page.getByRole('slider', { name: 'Saturation and brightness' })

/** As a browser whose storage is full, or closed to this page. */
async function keepNothing(page: Page) {
  await page.addInitScript(() => {
    for (const how of ['setItem', 'removeItem'] as const)
      Storage.prototype[how] = () => {
        throw new DOMException('no storage', 'QuotaExceededError')
      }
  })
}

test('the demo is signed out of and into again with any token', async ({ page }) => {
  await open(page, '/schedules')
  await rail(page).getByRole('link', { name: 'Sign out' }).click()
  await expect(page.getByText('Demo data: no API behind this page')).toBeVisible()
  await page.getByRole('button', { name: 'Sign in' }).click()
  await expect(page.getByText('Enter the API token.')).toBeVisible()
  await page.getByRole('textbox', { name: 'API token' }).fill('anything')
  await page.getByRole('button', { name: 'Sign in' }).click()
  await titled(page, 'Overview')
  await expect(rail(page)).toContainText('Demo')

  // To where the address says.
  await open(page, '/sign-in?to=%2Fdlq')
  await page.getByRole('textbox', { name: 'API token' }).fill('anything')
  await page.keyboard.press('Enter')
  await titled(page, 'DLQ')
})

test('the demo has no API to test, and its data level is a choice every page follows', async ({ page }) => {
  await open(page, '/settings')
  await expect(page.getByRole('region', { name: 'Session' })).toContainText('None behind this page: it shows demo data.')
  await expect(page.getByRole('button', { name: 'Test connection' })).toBeHidden()
  await expect(page.getByRole('region', { name: 'About this console' })).toContainText('nothing leaves the browser')
  const level = page.getByRole('group', { name: 'Data level' })
  await expect(level.getByRole('button', { name: 'History + telemetry' })).toHaveAttribute('aria-pressed', 'true')

  const system = async () => {
    await rail(page).getByRole('link', { name: 'System' }).click()
    await titled(page, 'System')
  }
  const processes = page.getByRole('region', { name: 'Processes' })
  const sync = page.getByRole('region', { name: 'History sync' })
  await system()
  await expect(processes.getByRole('table')).toBeVisible()
  await expect(page.getByRole('list', { name: 'Service health' }).getByRole('listitem')).toHaveCount(5)

  await page.goBack()
  await level.getByRole('button', { name: 'History (ClickHouse)' }).click()
  await system()
  await expect(processes).toContainText('Needs telemetry (the collector) on this deployment.')
  await expect(sync.getByRole('table')).toBeVisible()

  await page.goBack()
  await level.getByRole('button', { name: 'Live only (Postgres)' }).click()
  await system()
  await expect(sync).toContainText('Needs analytics (ClickHouse history) on this deployment.')
})

test('an address of no page says so, and leads home', async ({ page }) => {
  await open(page, '/nowhere')
  await titled(page, 'Not found')
  await expect(page.getByText('This page does not exist')).toBeVisible()
  await page.getByRole('link', { name: 'Go to the overview' }).click()
  await titled(page, 'Overview')
})

test('the guide is offered until it is turned down, and not again', async ({ page }) => {
  await open(page, '/')
  const offer = page.getByRole('note').filter({ hasText: 'New here?' })
  await offer.getByRole('button', { name: 'No thanks' }).click()
  await expect(offer).toBeHidden()
  await page.reload()
  await titled(page, 'Overview')
  await expect(offer).toBeHidden()
})

test('the guide goes on once the reader has done what a step asks', async ({ page }) => {
  await open(page, '/executions')
  await page.getByRole('button', { name: 'Guide', exact: true }).click()
  await page.getByRole('dialog', { name: 'What do you want to do?' }).getByRole('button', { name: 'Find out why a run failed' }).click()
  const step = page.getByRole('dialog').filter({ hasText: 'of 6' })
  await expect(step).toContainText('Show only the failed runs')
  await page.getByRole('main').getByRole('group', { name: 'State' }).getByRole('button', { name: /^Failed/ }).click()
  await expect(step).toContainText('Open one')
  await expect(page).toHaveURL(/state=failed/)
})

test('an ID is copied whole', async ({ page, context }) => {
  await context.grantPermissions(['clipboard-read', 'clipboard-write'])
  await open(page, '/executions')
  await page.getByRole('table').getByRole('row').nth(1).getByRole('link').first().click()
  const copy = page.getByRole('dialog').locator('button.copy').last()
  await copy.click()
  await expect(copy).toHaveAccessibleName('Copied')
  const id = new URLSearchParams(new URL(page.url()).hash.split('?')[1]).get('run')
  expect(id).toBeTruthy()
  expect(await page.evaluate(() => navigator.clipboard.readText())).toBe(id)
})

test.describe('the main color', () => {
  test.beforeEach(async ({ page }) => {
    await open(page, '/settings')
    await expect(code(page)).toHaveValue('#1a7340')
  })

  test('is one of the quick picks, or back to the default', async ({ page }) => {
    const reset = page.getByRole('button', { name: 'Reset to default' })
    await expect(reset).toBeDisabled()
    await expect(page.getByRole('button', { name: 'Green' })).toHaveAttribute('aria-pressed', 'true')
    for (const [name, hex] of [['Blue', '#2450b8'], ['Pink', '#a8286f'], ['Orange', '#a9480c']]) {
      await page.getByRole('button', { name }).click()
      await expect(page.getByRole('button', { name })).toHaveAttribute('aria-pressed', 'true')
      await expect(code(page)).toHaveValue(hex)
      expect(await main(page)).toBe(hex)
      expect(await page.evaluate(() => localStorage.getItem('reflowfy.color'))).toBe(hex)
    }
    await reset.click()
    await expect(code(page)).toHaveValue('#1a7340')
    expect(await main(page)).toBe('#1a7340')
    // No pick, not a pick of the default.
    expect(await page.evaluate(() => localStorage.getItem('reflowfy.color'))).toBeNull()
  })

  test('is taken as typed once it is a color, and put back when it is not', async ({ page }) => {
    await code(page).fill('#12')
    await expect(code(page)).toHaveAttribute('aria-invalid', 'true')
    expect(await main(page)).not.toBe('#12')
    await code(page).fill(' 0AF ')
    await expect(code(page)).toHaveAttribute('aria-invalid', 'false')
    expect(await main(page)).toBe('#00aaff')
    await code(page).fill('nonsense')
    await page.getByRole('heading', { name: 'Appearance' }).click()
    await expect(code(page)).toHaveValue('#00aaff')
  })

  for (const [hex, ink] of [['#000000', '#ffffff'], ['#ffffff', '#000000'], ['#808080', '#000000']])
    test(`can be read on when it is ${hex}`, async ({ page }) => {
      await code(page).fill(hex)
      await expect(page.getByRole('slider', { name: 'Hue' })).toHaveValue('0')
      const drawn = () => page.evaluate(() => Object.fromEntries(['--main', '--main-ink', '--main-text-light', '--main-text-dark'].map((v) => [v, document.documentElement.style.getPropertyValue(v)])))
      expect(await drawn()).toMatchObject({ '--main': hex, '--main-ink': ink })
      // Written on the page, it is as far from the ground as text must be, in either theme.
      const contrast = (a: string, b: string) => {
        const light = (h: string) => {
          const [r, g, bl] = [1, 3, 5].map((i) => parseInt(h.slice(i, i + 2), 16) / 255).map((c) => (c <= 0.04045 ? c / 12.92 : ((c + 0.055) / 1.055) ** 2.4))
          return 0.2126 * r + 0.7152 * g + 0.0722 * bl
        }
        const [lo, hi] = [light(a), light(b)].sort((x, y) => x - y)
        return (hi + 0.05) / (lo + 0.05)
      }
      const now = await drawn()
      expect(contrast(now['--main-text-light'], '#f5f6f8')).toBeGreaterThanOrEqual(4.5)
      expect(contrast(now['--main-text-dark'], '#1e232c')).toBeGreaterThanOrEqual(4.5)
    })

  test('is moved with the keys, and keeps its hue through black', async ({ page }) => {
    await page.getByRole('slider', { name: 'Hue' }).fill('300')
    const [, s, v] = /Saturation (\d+)%, brightness (\d+)%/.exec((await area(page).getAttribute('aria-valuetext'))!)!.map(Number)
    await area(page).focus()
    await page.keyboard.press('ArrowRight')
    await page.keyboard.press('ArrowUp')
    await expect(area(page)).toHaveAttribute('aria-valuetext', `Saturation ${s + 1}%, brightness ${v + 1}%`)
    await page.keyboard.press('Shift+ArrowLeft')
    await expect(area(page)).toHaveAttribute('aria-valuetext', `Saturation ${s - 9}%, brightness ${v + 1}%`)
    const before = await code(page).inputValue()
    await page.keyboard.press('Home')
    await expect(code(page)).toHaveValue(before)
    for (let i = 0; i < 10; i++) await page.keyboard.press('Shift+ArrowDown')
    await expect(code(page)).toHaveValue('#000000')
    await expect(page.getByRole('slider', { name: 'Hue' })).toHaveValue('300')
    for (let i = 0; i < 10; i++) await page.keyboard.press('Shift+ArrowUp')
    await expect(area(page)).toHaveAttribute('aria-valuetext', `Saturation ${s - 9}%, brightness 100%`)
    // Purple still: green is the least of it.
    expect(await code(page).inputValue()).toMatch(/^#ff..ff$/)
  })

  test('is dragged to, and not moved by a pointer that only passes over', async ({ page }) => {
    await area(page).scrollIntoViewIfNeeded()
    const box = (await area(page).boundingBox())!
    const before = await code(page).inputValue()
    await page.mouse.move(box.x + 20, box.y + 20)
    await page.mouse.move(box.x + 60, box.y + 40)
    await expect(code(page)).toHaveValue(before)
    await page.mouse.down()
    await page.mouse.move(box.x - 40, box.y + box.height + 40, { steps: 4 })
    await expect(area(page)).toHaveAttribute('aria-valuetext', 'Saturation 0%, brightness 0%')
    await page.mouse.up()
    await page.mouse.move(box.x + 60, box.y + 40)
    await expect(area(page)).toHaveAttribute('aria-valuetext', 'Saturation 0%, brightness 0%')
  })
})

test('a browser that keeps nothing shows the color, the theme and the width picked all the same', async ({ page }) => {
  await keepNothing(page)
  await page.emulateMedia({ colorScheme: 'light' })
  await open(page, '/settings')
  await page.getByRole('button', { name: 'Purple' }).click()
  await expect(code(page)).toHaveValue('#7a35b0')
  await page.getByRole('button', { name: 'Reset to default' }).click()
  await expect(code(page)).toHaveValue('#1a7340')
  await page.getByRole('button', { name: 'Dark', exact: true }).click()
  await expect(page.locator('html')).toHaveAttribute('data-theme', 'dark')

  await open(page, '/pipelines/customer_sync')
  const handle = page.getByRole('separator', { name: 'Resize panel' })
  await handle.focus()
  await page.keyboard.press('Shift+ArrowLeft')
  await expect(handle).toHaveAttribute('aria-valuenow', '820')
})

test('a saved color or theme that is none is passed over', async ({ page }) => {
  await page.addInitScript(() => {
    localStorage.setItem('reflowfy.color', 'mauve')
    localStorage.setItem('reflowfy.theme', 'sepia')
  })
  await open(page, '/settings')
  await expect(code(page)).toHaveValue('#1a7340')
  await expect(page.locator('html')).not.toHaveAttribute('data-theme')
  await expect(page.getByRole('group', { name: 'Theme' }).getByRole('button', { name: 'Same as device' })).toHaveAttribute('aria-pressed', 'true')
})
