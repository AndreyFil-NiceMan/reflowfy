import { readFileSync } from 'node:fs'
import { fireEvent, screen } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { applyMainColor, contrast, hexToHsv, hsvToHex, parseHex, PRESETS, saveMainColor, savedMainColor, shades } from '../../src/lib/mainColor'
import { fakeApi } from './fakeApi'
import { onSource, renderAt } from './render'

const style = (name: string) => document.documentElement.style.getPropertyValue(name)

afterEach(() => document.documentElement.removeAttribute('style'))

// Every hue, from white to black and grey to vivid.
const EVERY = [...Array(24).keys()].flatMap((h) => [0, 0.25, 0.5, 0.75, 1].flatMap((s) => [0, 0.25, 0.5, 0.6, 0.75, 1].map((v) => hsvToHex({ h: h * 15, s, v }))))

describe('the main color', () => {
  it('is green until one is picked, as the stylesheet has it', () => {
    const css = readFileSync('src/index.css', 'utf8')
    const { main, ink, deep, text, textDark } = shades(savedMainColor())
    expect(main).toBe(PRESETS[0].hex)
    for (const line of [`--main: ${main};`, `--main-ink: ${ink};`, `--main-deep: ${deep};`, `--main-text-light: ${text};`, `--main-text-dark: ${textDark};`]) expect(css).toContain(line)
  })

  it('can be read wherever it is used, whatever was picked', () => {
    for (const hex of EVERY) {
      const { ink, deep, text, wash, textDark, washDark } = shades(hex)
      for (const [a, b] of [[ink, hex], [ink, deep], [text, wash], [text, '#ffffff'], [text, '#f5f6f8'], [textDark, washDark], [textDark, '#0f1217'], [textDark, '#171b22'], [textDark, '#1e232c']])
        expect(contrast(a, b), `${a} on ${b}, picked ${hex}`).toBeGreaterThanOrEqual(4.5)
    }
  })

  it('leaves a color that is dark enough as it is', () => {
    for (const { hex } of PRESETS) expect(shades(hex)).toMatchObject({ ink: '#ffffff', text: hex })
  })

  it('goes to hue, saturation and value and back unchanged', () => {
    for (const hex of EVERY) expect(hsvToHex(hexToHsv(hex))).toBe(hex)
  })

  it('reads the codes a person types', () => {
    expect(parseHex(' #FFCC00 ')).toBe('#ffcc00')
    expect(parseHex('fc0')).toBe('#ffcc00')
    for (const bad of ['', '#12', 'green', '#12345g']) expect(parseHex(bad)).toBeNull()
  })

  it('is the default when the saved one is no color or cannot be read', () => {
    localStorage.setItem('reflowfy.color', 'url(x)')
    expect(savedMainColor()).toBe(PRESETS[0].hex)
    vi.spyOn(Storage.prototype, 'getItem').mockImplementation(() => {
      throw new Error('blocked')
    })
    expect(savedMainColor()).toBe(PRESETS[0].hex)
  })

  it('still applies where the browser keeps nothing', () => {
    vi.spyOn(Storage.prototype, 'setItem').mockImplementation(() => {
      throw new Error('blocked')
    })
    saveMainColor('#ffcc00')
    applyMainColor('#ffcc00')
    expect(style('--main')).toBe('#ffcc00')
    expect(style('--main-ink')).toBe('#000000')
  })
})

describe('the picker in Settings', () => {
  const open = async () => {
    fakeApi()
    const page = await renderAt('/settings')
    await onSource('live')
    return page
  }
  const code = () => screen.getByRole('textbox', { name: 'Color code' })
  const area = () => screen.getByRole('slider', { name: 'Saturation and brightness' })
  const hue = () => screen.getByRole('slider', { name: 'Hue' })

  it('applies a quick color at once and remembers it', async () => {
    const page = await open()
    expect(screen.getByRole('button', { name: 'Green' })).toHaveAttribute('aria-pressed', 'true')
    await page.user.click(screen.getByRole('button', { name: 'Purple' }))
    expect(style('--main')).toBe('#7a35b0')
    expect(code()).toHaveValue('#7a35b0')
    page.unmount()
    await renderAt('/settings')
    expect(code()).toHaveValue('#7a35b0')
  })

  it('resets to the default, and keeps no pick', async () => {
    const { user } = await open()
    const reset = screen.getByRole('button', { name: 'Reset to default' })
    expect(reset).toBeDisabled()
    await user.click(screen.getByRole('button', { name: 'Purple' }))
    await user.click(reset)
    expect(style('--main')).toBe(PRESETS[0].hex)
    expect(code()).toHaveValue(PRESETS[0].hex)
    expect(screen.getByRole('button', { name: 'Green' })).toHaveAttribute('aria-pressed', 'true')
    expect(localStorage.getItem('reflowfy.color')).toBeNull()
    expect(reset).toBeDisabled()
  })

  it('takes a typed code once it is one, and puts back the color when it is not', async () => {
    const { user } = await open()
    await user.clear(code())
    await user.type(code(), '#ff88')
    expect(code()).toHaveAttribute('aria-invalid', 'true')
    await user.type(code(), '00')
    expect(style('--main')).toBe('#ff8800')
    await user.type(code(), 'zz')
    await user.tab()
    expect(code()).toHaveValue('#ff8800')
  })

  it('moves by the arrow keys, and keeps the hue through black', async () => {
    const { user } = await open()
    fireEvent.change(hue(), { target: { value: '240' } })
    area().focus()
    await user.keyboard('{Shift>}' + '{ArrowDown}'.repeat(10) + '{/Shift}')
    expect(style('--main')).toBe('#000000')
    expect(hue()).toHaveValue('240')
    await user.keyboard('{Shift>}' + '{ArrowUp}'.repeat(10) + '{ArrowRight}'.repeat(10) + '{/Shift}')
    expect(style('--main')).toBe('#0000ff')
    await user.keyboard('{ArrowLeft}x')
    expect(area()).toHaveAttribute('aria-valuetext', 'Saturation 99%, brightness 100%')
  })
})
