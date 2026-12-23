import { readFileSync } from 'node:fs'
import { screen, within } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { applyMainColor, MAIN_COLORS, saveMainColor, savedMainColor } from '../../src/lib/mainColor'
import { fakeApi } from './fakeApi'
import { onSource, renderAt } from './render'

const main = () => document.documentElement.style.getPropertyValue('--main')

afterEach(() => document.documentElement.style.removeProperty('--main'))

const rgb = (hex: string) => [1, 3, 5].map((i) => parseInt(hex.slice(i, i + 2), 16))
const luminance = (color: number[]) => {
  const [r, g, b] = color.map((c) => (c / 255 <= 0.04045 ? c / 255 / 12.92 : ((c / 255 + 0.055) / 1.055) ** 2.4))
  return 0.2126 * r + 0.7152 * g + 0.0722 * b
}
const contrast = (a: number[], b: number[]) => {
  const [dark, light] = [luminance(a), luminance(b)].sort((x, y) => x - y)
  return (light + 0.05) / (dark + 0.05)
}

describe('the main color', () => {
  it('is green until one is picked, as the stylesheet has it', () => {
    expect(savedMainColor().name).toBe('Green')
    expect(readFileSync('src/index.css', 'utf8')).toContain(`--main: ${savedMainColor().hex};`)
  })

  it.each(MAIN_COLORS)('$name can be read on white and on its own wash', ({ hex }) => {
    const color = rgb(hex)
    expect(contrast(color, [255, 255, 255])).toBeGreaterThanOrEqual(4.5)
    expect(contrast(color, color.map((c) => c * 0.1 + 255 * 0.9))).toBeGreaterThanOrEqual(4.5)
  })

  it('is the default when the saved one is unknown or cannot be read', () => {
    localStorage.setItem('reflowfy.color', 'Mauve')
    expect(savedMainColor().name).toBe('Green')
    vi.spyOn(Storage.prototype, 'getItem').mockImplementation(() => {
      throw new Error('blocked')
    })
    expect(savedMainColor().name).toBe('Green')
  })

  it('still applies where the browser keeps nothing', () => {
    vi.spyOn(Storage.prototype, 'setItem').mockImplementation(() => {
      throw new Error('blocked')
    })
    saveMainColor(MAIN_COLORS[2])
    applyMainColor(MAIN_COLORS[2])
    expect(main()).toBe('#2450b8')
  })

  it('is picked in Settings, applied at once and remembered', async () => {
    fakeApi()
    const first = await renderAt('/settings')
    await onSource('live')
    const swatch = (name: string) => within(screen.getByRole('group', { name: 'Main color' })).getByRole('radio', { name })
    expect(swatch('Green')).toBeChecked()
    await first.user.click(swatch('Purple'))
    expect(main()).toBe('#7a35b0')
    expect(swatch('Purple')).toBeChecked()
    expect(swatch('Green')).not.toBeChecked()

    first.unmount()
    await renderAt('/settings')
    expect(swatch('Purple')).toBeChecked()
  })
})
