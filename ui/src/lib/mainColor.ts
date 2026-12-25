// The console's main color: actions, links, focus and the current page. Any color can be picked, in
// Settings; it is kept in this browser. What is drawn from it (`shades`) stays readable for all of them.

/** Quick picks. The first is the default, and the value `--main` has in index.css. */
export const PRESETS = [
  { name: 'Green', hex: '#1a7340' },
  { name: 'Teal', hex: '#0f6e78' },
  { name: 'Blue', hex: '#2450b8' },
  { name: 'Indigo', hex: '#4a3fb5' },
  { name: 'Purple', hex: '#7a35b0' },
  { name: 'Pink', hex: '#a8286f' },
  { name: 'Orange', hex: '#a9480c' },
  { name: 'Slate', hex: '#46536a' },
] as const

type Rgb = [number, number, number]

/** Hue 0–360, saturation and value 0–1. */
export interface Hsv {
  h: number
  s: number
  v: number
}

const toRgb = (hex: string) => [1, 3, 5].map((i) => parseInt(hex.slice(i, i + 2), 16)) as Rgb
const toHex = (rgb: Rgb) => `#${rgb.map((c) => Math.round(c).toString(16).padStart(2, '0')).join('')}`

/** `#rrggbb` in lower case from what a person may type, or null. */
export function parseHex(text: string): string | null {
  const digits = /^#?([0-9a-f]{3}|[0-9a-f]{6})$/i.exec(text.trim())?.[1].toLowerCase()
  if (!digits) return null
  return `#${digits.length === 3 ? [...digits].map((d) => d + d).join('') : digits}`
}

export function hexToHsv(hex: string): Hsv {
  const [r, g, b] = toRgb(hex).map((c) => c / 255)
  const v = Math.max(r, g, b)
  const range = v - Math.min(r, g, b)
  const sixth = range === 0 ? 0 : v === r ? ((g - b) / range + 6) % 6 : v === g ? (b - r) / range + 2 : (r - g) / range + 4
  return { h: sixth * 60, s: v === 0 ? 0 : range / v, v }
}

export function hsvToHex({ h, s, v }: Hsv): string {
  const channel = (n: number) => {
    const k = (n + h / 60) % 6
    return 255 * (v - v * s * Math.max(0, Math.min(k, 4 - k, 1)))
  }
  return toHex([channel(5), channel(3), channel(1)])
}

const mix = (a: Rgb, b: Rgb, part: number) => a.map((c, i) => c * part + b[i] * (1 - part)) as Rgb

function luminance(rgb: Rgb): number {
  const [r, g, b] = rgb.map((c) => (c / 255 <= 0.04045 ? c / 255 / 12.92 : ((c / 255 + 0.055) / 1.055) ** 2.4))
  return 0.2126 * r + 0.7152 * g + 0.0722 * b
}

export function contrast(a: string, b: string): number {
  const [dark, light] = [luminance(toRgb(a)), luminance(toRgb(b))].sort((x, y) => x - y)
  return (light + 0.05) / (dark + 0.05)
}

const READABLE = 4.5
const WHITE: Rgb = [255, 255, 255]
const BLACK: Rgb = [0, 0, 0]
/** Per theme, the plain background the color is hardest to read on: `--ground` in light, `--surface-2` in dark. */
const GROUND = '#f5f6f8'
const GROUND_DARK = '#1e232c'
/** `--surface` in dark, which the wash is mixed on. */
const SURFACE_DARK: Rgb = [23, 27, 34]

export function shades(hex: string) {
  const rgb = toRgb(hex)
  const wash = toHex(mix(rgb, WHITE, 0.1))
  const ink = contrast(hex, '#ffffff') >= READABLE ? '#ffffff' : '#000000'
  let text = hex
  for (let part = 0.98; contrast(text, wash) < READABLE || contrast(text, GROUND) < READABLE; part -= 0.02) text = toHex(mix(rgb, BLACK, part))
  let textDark = hex
  let washDark = ''
  for (let part = 1; ; part -= 0.02) {
    const lighter = mix(rgb, WHITE, part)
    textDark = toHex(lighter)
    washDark = toHex(mix(lighter, SURFACE_DARK, 0.14))
    if (contrast(textDark, washDark) >= READABLE && contrast(textDark, GROUND_DARK) >= READABLE) break
  }
  // The hover moves away from the ink, so what is written on it only gets clearer.
  return { main: hex, ink, deep: toHex(mix(rgb, ink === '#ffffff' ? BLACK : WHITE, 0.84)), text, wash, textDark, washDark }
}

export const DEFAULT_COLOR = PRESETS[0].hex

const KEY = 'reflowfy.color'

export function savedMainColor(): string {
  let saved: string | null = null
  try {
    saved = localStorage.getItem(KEY)
  } catch {
    // No storage: the default.
  }
  return parseHex(saved ?? '') ?? DEFAULT_COLOR
}

export function saveMainColor(hex: string) {
  try {
    localStorage.setItem(KEY, hex)
  } catch {
    // No storage: the color lasts as long as this page.
  }
}

/** Back to no pick, not a pick of the default: this browser follows the default if it ever changes. */
export function forgetMainColor() {
  try {
    localStorage.removeItem(KEY)
  } catch {
    // No storage: nothing was kept.
  }
}

export function applyMainColor(hex: string) {
  const { main, ink, deep, text, textDark } = shades(hex)
  const { style } = document.documentElement
  style.setProperty('--main', main)
  style.setProperty('--main-ink', ink)
  style.setProperty('--main-deep', deep)
  style.setProperty('--main-text-light', text)
  style.setProperty('--main-text-dark', textDark)
}
