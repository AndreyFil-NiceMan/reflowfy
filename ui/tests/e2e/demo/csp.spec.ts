// The API serves the console with a strict policy (reflowfy/api/ui.py): no inline style or script.
// The preview server sends none, so it is added here, and the browser logs (the fixture fails on)
// whatever it refuses. The parts that open over the page are the ones that would add a <style>.
import { readFileSync } from 'node:fs'
import { expect, open, openRun, pick, test, titled } from '../fixtures'

const source = readFileSync(new URL('../../../../reflowfy/api/ui.py', import.meta.url), 'utf8')
const POLICY = [...source.matchAll(/"([a-z]+-(?:src|uri|action|ancestors) '[^"]*)"/g)].map((m) => m[1]).join('')

test('lists, menus, panels and dialogs open under the policy the API sends', async ({ page }) => {
  expect(POLICY).toContain("style-src 'self'")
  await page.route('**/*', async (route) => {
    const answer = await route.fetch()
    await route.fulfill({ response: answer, headers: { ...answer.headers(), 'content-security-policy': POLICY } })
  })
  await open(page, '/executions?state=active')
  await titled(page, 'Executions')
  await pick(page, page.getByRole('combobox', { name: 'Started by' }), /Schedule/)
  await pick(page, page.getByRole('combobox', { name: 'Pipeline' }), 'customer_sync')
  await openRun(page, page.getByRole('table').getByRole('row').nth(1))
  await page.getByRole('button', { name: 'More' }).click()
  await page.getByRole('menuitem', { name: /Send to DLQ/ }).click()
  const queue = page.getByRole('dialog', { name: 'Send to the DLQ' })
  await queue.getByRole('button', { name: /^Back to / }).click()
  await expect(queue).toBeHidden()
  await page.getByRole('button', { name: 'Cancel', exact: true }).click()
  await page.getByRole('dialog', { name: 'Cancel this execution?' }).getByRole('button', { name: 'Cancel execution' }).click()
  await expect(page.getByRole('region', { name: 'Notifications' })).toContainText('were cancelled')
})
