// The guide in a real browser: what only a real layout can show, that each step's card is on
// screen, beside what it points at, and that the page under it can still be used.
import { LESSONS } from '../../../src/lib/guide'
import { expect, open, test } from '../fixtures'

for (const lesson of LESSONS) {
  test(`"${lesson.title}" points at something on every step`, async ({ page }) => {
    await open(page, '/')
    await page.getByRole('button', { name: 'Open the guide' }).click()
    await page.getByRole('button', { name: new RegExp(`^${lesson.title}`) }).click()
    const card = page.locator('.guide-card')
    const spot = page.locator('.guide-spot')
    for (const [i, step] of lesson.steps.entries()) {
      await expect(card).toContainText(`${i + 1} of ${lesson.steps.length}`)
      await expect(card.getByRole('heading', { name: step.title })).toBeFocused()
      await expect(spot).toBeVisible()
      await expect(card).toBeInViewport({ ratio: 1 })
      // A tall panel leaves no free side for the card: its heading, at least, stays readable.
      await expect(async () => {
        const [a, b] = [(await card.boundingBox())!, (await spot.boundingBox())!]
        const apart = a.x >= b.x + b.width || b.x >= a.x + a.width || b.y >= a.y + a.height
        expect(apart || a.y >= b.y + Math.min(b.height, 120), 'the card covers what it points at').toBe(true)
      }).toPass({ timeout: 5000 })
      await card.getByRole('button', { name: i === lesson.steps.length - 1 ? 'Finish' : step.task ? 'Do it for me' : 'Next' }).click()
    }
    await expect(page.getByRole('button', { name: new RegExp(`^${lesson.title}.*Done$`) })).toBeVisible()
  })
}

test('the reader does the steps on the real page, and a dialog is not in the way', async ({ page }) => {
  await open(page, '/')
  await page.getByRole('button', { name: 'Guide', exact: true }).click()
  await page.getByRole('button', { name: /^Run a pipeline/ }).click()
  const card = page.locator('.guide-card')
  await expect(card).toContainText('Choose a pipeline')
  await page.getByRole('button', { name: 'Run pipeline' }).click()
  const picker = page.getByRole('dialog', { name: 'Which pipeline do you want to run?' })
  await expect(picker).toBeVisible()
  await expect(card).toBeHidden()
  await picker.getByLabel('Pipeline').selectOption('orders_to_kafka')
  await picker.getByRole('button', { name: 'Continue to parameters' }).click()
  await expect(card).toContainText('Fill in its parameters')
})
