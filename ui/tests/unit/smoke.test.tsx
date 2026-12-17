import { screen } from '@testing-library/react'
import { describe, it } from 'vitest'
import { fakeApi, noApi } from './fakeApi'
import { onSource, renderAt, titled } from './render'

describe('smoke', () => {
  it('runs on the mock without an API', async () => {
    noApi()
    await renderAt('/executions')
    await onSource('mock')
    await titled('Executions')
  })
  it('runs live against the API', async () => {
    fakeApi()
    await renderAt('/executions')
    await onSource('live')
    await titled('Executions')
    await screen.findAllByText(/orders_sync/)
  })
})
