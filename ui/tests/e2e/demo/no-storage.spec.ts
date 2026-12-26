// Browsers that give the page no storage: full, or blocked by a policy.
import { expect, open, test } from '../fixtures'

test.describe('with a storage that is full', () => {
  test.beforeEach(async ({ page }) => {
    await page.addInitScript(() => {
      Storage.prototype.setItem = () => {
        throw new DOMException('no storage', 'QuotaExceededError')
      }
    })
    await open(page, '/')
  })

  test('the guide opens, and is not offered again', async ({ page }) => {
    await page.getByRole('button', { name: 'Guide', exact: true }).click()
    await expect(page.getByRole('dialog', { name: 'What do you want to do?' })).toBeVisible()
    await page.keyboard.press('Escape')
    await expect(page.getByText('New here?')).toBeHidden()
  })

  test('the guide can be turned down', async ({ page }) => {
    await page.getByRole('button', { name: 'No thanks' }).click()
    await expect(page.getByText('New here?')).toBeHidden()
  })
})

test('the console opens where the browser blocks its storage', async ({ page }) => {
  await page.addInitScript(() => {
    Object.defineProperty(window, 'localStorage', {
      get() {
        throw new DOMException('Access is denied', 'SecurityError')
      },
    })
  })
  await open(page, '/')
  await expect(page.getByRole('heading', { name: 'Overview' })).toBeVisible()
  await page.getByRole('button', { name: 'No thanks' }).click()
  await expect(page.getByText('New here?')).toBeHidden()
})
