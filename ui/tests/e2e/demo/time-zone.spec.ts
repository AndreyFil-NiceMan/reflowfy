import { demoAt, expect, open, test } from '../fixtures'

test.use({ timezoneId: 'Europe/London' })

test('a demo schedule at 02:20 in Israel runs next at that moment, whatever the time zone of the reader', async ({ page }) => {
  await demoAt(page, '2026-12-17T12:02:30Z')
  await open(page, '/schedules')
  const nightly = page.getByRole('row', { name: /orders_to_kafka/ })
  await expect(nightly).toContainText('daily at 02:20 Asia/Jerusalem')
  await expect(nightly).toContainText('Tomorrow 00:20')
})
