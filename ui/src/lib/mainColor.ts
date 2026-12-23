// The console's main color: actions, links, focus and the current page (`--main` in index.css, from
// which its hover and wash follow). Picked in Settings, kept in this browser.
//
// Each has at least 4.5:1 contrast with white and with its own wash. No red: red means failure.

export interface MainColor {
  name: string
  hex: string
}

/** The first is the default, and the value `--main` has in index.css. */
export const MAIN_COLORS: readonly MainColor[] = [
  { name: 'Green', hex: '#1a7340' },
  { name: 'Teal', hex: '#0f6e78' },
  { name: 'Blue', hex: '#2450b8' },
  { name: 'Indigo', hex: '#4a3fb5' },
  { name: 'Purple', hex: '#7a35b0' },
  { name: 'Pink', hex: '#a8286f' },
  { name: 'Orange', hex: '#a9480c' },
  { name: 'Slate', hex: '#46536a' },
]

const KEY = 'reflowfy.color'

export function savedMainColor(): MainColor {
  let name: string | null = null
  try {
    name = localStorage.getItem(KEY)
  } catch {
    // No storage: the default.
  }
  return MAIN_COLORS.find((c) => c.name === name) ?? MAIN_COLORS[0]
}

export function saveMainColor(color: MainColor) {
  try {
    localStorage.setItem(KEY, color.name)
  } catch {
    // No storage: the color lasts as long as this page.
  }
}

export function applyMainColor(color: MainColor) {
  document.documentElement.style.setProperty('--main', color.hex)
}
