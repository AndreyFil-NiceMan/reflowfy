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

test('the reader does the steps on the real page', async ({ page }) => {
  await open(page, '/')
  await page.getByRole('button', { name: 'Guide', exact: true }).click()
  await page.getByRole('button', { name: /^Run a pipeline/ }).click()
  const card = page.locator('.guide-card')
  await expect(card).toContainText('Choose a pipeline')
  // The card leaves the folders in sight: a click on a covered one would wait for good.
  await expect(card).toContainText('Open a folder')
  for (const folder of await page.locator('.folder-toggle').all()) await folder.click()
  await page.getByRole('link', { name: 'Run orders_to_kafka' }).click()
  await expect(card).toContainText('Fill in its parameters')
})

test('the guide goes on in the panel of the run the reader selects', async ({ page }) => {
  await open(page, '/')
  await page.getByRole('button', { name: 'Guide', exact: true }).click()
  await page.getByRole('button', { name: /^Find out why a run failed/ }).click()
  const card = page.locator('.guide-card')
  while (!(await card.innerText()).includes('Select a run.')) await card.getByRole('button', { name: /^(Next|Do it for me)$/ }).click()
  await page.getByRole('table').getByRole('row').nth(1).getByRole('cell').first().click()
  await expect(page.getByRole('dialog').getByRole('tablist', { name: 'Execution details' })).toBeVisible()
  await expect(card).toBeVisible()
  await expect(card).not.toContainText('Select a run')
})
