// A page writes to its own address only while it is the one the reader is on.
import { act, renderHook } from '@testing-library/react'
import type { ComponentProps, ReactNode } from 'react'
import { MemoryRouter, useLocation } from 'react-router-dom'
import { expect, it } from 'vitest'
import { Router, useAddressParams } from '../../src/lib/addressParams'

/** The hook on the Overview, the router being at `at` and on its way to `to`. */
function onOverview(at: string, to?: string) {
  const router = { state: { location: { pathname: at }, navigation: { location: to && { pathname: to } } } } as unknown as ComponentProps<typeof Router>['value']
  const wrapper = ({ children }: { children: ReactNode }) => (
    <MemoryRouter initialEntries={['/']}>
      <Router value={router}>{children}</Router>
    </MemoryRouter>
  )
  const { result } = renderHook(() => ({ change: useAddressParams()[1], search: useLocation().search }), { wrapper })
  let wrote = false
  act(() => void (wrote = result.current.change((params) => params.set('last', '60'))))
  return { wrote, search: result.current.search }
}

it('writes while the reader stays, also when only its query is about to change', () => {
  expect(onOverview('/')).toEqual({ wrote: true, search: '?last=60' })
  expect(onOverview('/', '/')).toEqual({ wrote: true, search: '?last=60' })
})

it('writes nothing on the way to another page, nor once the router is there and the page not yet drawn', () => {
  expect(onOverview('/', '/executions')).toEqual({ wrote: false, search: '' })
  expect(onOverview('/executions')).toEqual({ wrote: false, search: '' })
})
