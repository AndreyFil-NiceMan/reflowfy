import { demoAt, expect, open, test } from '../fixtures'

test.use({ timezoneId: 'Asia/Jerusalem' })

test('a demo schedule at 02:20 UTC runs next at that moment, whatever the time zone', async ({ page }) => {
  await demoAt(page, '2026-12-17T12:02:30Z')
  await open(page, '/schedules')
  const nightly = page.getByRole('row', { name: /orders_to_kafka/ })
  await expect(nightly).toContainText('daily at 02:20 UTC')
  await expect(nightly).toContainText('Tomorrow 04:20')
})
