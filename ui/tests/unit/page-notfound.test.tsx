import { screen } from '@testing-library/react'
import { describe, expect, it } from 'vitest'
import { noApi } from './fakeApi'
import { onSource, renderAt, titled } from './render'

describe('An unknown page', () => {
  it('says it does not exist and links to the overview', async () => {
    noApi()
    const { user, router } = await renderAt('/no/such/page')
    await onSource('mock')
    await titled('Not found')
    expect(screen.getByText('This page does not exist')).toBeInTheDocument()
    await user.click(screen.getByRole('link', { name: 'Go to the overview' }))
    expect(router.state.location.pathname).toBe('/')
  })
})
