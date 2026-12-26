import { expect, open, test, titled } from '../fixtures'

test('the console shows the deployment, and follows it live', async ({ page, api, server }) => {
  await open(page, '/executions', server)
  await titled(page, 'Executions')
  await expect(page.getByRole('complementary', { name: 'Main' })).toContainText('Live')
  await expect(page.getByRole('table')).toContainText('orders_sync')
  await expect.poll(() => api.streams!.length).toBeGreaterThan(0)
})
