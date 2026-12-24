import { readFileSync } from 'node:fs'
import { act, screen } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { fakeApi } from './fakeApi'
import { onSource, renderAt } from './render'

const root = document.documentElement
const beforePaint = () => new Function(readFileSync('public/theme.js', 'utf8'))()

afterEach(() => {
  vi.restoreAllMocks()
  delete root.dataset.theme
})

const open = async () => {
  fakeApi()
  const page = await renderAt('/settings')
  await onSource('live')
  return page
}
const pressed = (name: string) => expect(screen.getByRole('button', { name })).toHaveAttribute('aria-pressed', 'true')

/** A device whose dark setting the test turns on and off. */
function device(dark: boolean) {
  const listeners = new Set<() => void>()
  const query = {
    matches: dark,
    addEventListener: (_: string, tell: () => void) => listeners.add(tell),
    removeEventListener: (_: string, tell: () => void) => listeners.delete(tell),
  }
  vi.spyOn(window, 'matchMedia').mockReturnValue(query as unknown as MediaQueryList)
  return (next: boolean) => {
    query.matches = next
    listeners.forEach((tell) => tell())
  }
}

describe('the theme', () => {
  it('is the device’s until one is picked, and follows it when it changes', async () => {
    const turn = device(true)
    await open()
    pressed('Same as device')
    expect(root.dataset.theme).toBeUndefined()
    screen.getByRole('button', { name: 'Switch to light mode' })
    act(() => turn(false))
    screen.getByRole('button', { name: 'Switch to dark mode' })
  })

  it('switches from the top bar, and Settings shows it', async () => {
    const { user } = await open()
    await user.click(screen.getByRole('button', { name: 'Switch to dark mode' }))
    expect(root.dataset.theme).toBe('dark')
    pressed('Dark')
    await user.click(screen.getByRole('button', { name: 'Switch to light mode' }))
    expect(root.dataset.theme).toBe('light')
    pressed('Light')
  })

  it('is set again before the next page paints, until the device decides again', async () => {
    const { user } = await open()
    await user.click(screen.getByRole('button', { name: 'Dark' }))
    delete root.dataset.theme
    beforePaint()
    expect(root.dataset.theme).toBe('dark')
    await user.click(screen.getByRole('button', { name: 'Same as device' }))
    expect(root.dataset.theme).toBeUndefined()
    beforePaint()
    expect(root.dataset.theme).toBeUndefined()
  })

  it('ignores a saved value that is no theme', () => {
    localStorage.setItem('reflowfy.theme', 'neon')
    beforePaint()
    expect(root.dataset.theme).toBeUndefined()
  })

  it('still switches where the browser keeps nothing', async () => {
    const { user } = await open()
    for (const method of ['getItem', 'setItem'] as const)
      vi.spyOn(Storage.prototype, method).mockImplementation(() => {
        throw new Error('blocked')
      })
    expect(beforePaint).not.toThrow()
    await user.click(screen.getByRole('button', { name: 'Dark' }))
    expect(root.dataset.theme).toBe('dark')
  })
})
