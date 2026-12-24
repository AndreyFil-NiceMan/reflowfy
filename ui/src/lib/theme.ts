// Light or dark. The device decides until the reader picks one, in Settings or the top bar; the pick is
// kept in this browser and set as `data-theme` on <html> (public/theme.js sets it before the first
// paint). The colors are in index.css: `light-dark(light, dark)`.
import { useSyncExternalStore } from 'react'

export const THEMES = [
  ['system', 'Same as device'],
  ['light', 'Light'],
  ['dark', 'Dark'],
] as const

export type Theme = (typeof THEMES)[number][0]

const KEY = 'reflowfy.theme'
const deviceDark = () => window.matchMedia('(prefers-color-scheme: dark)')
const listeners = new Set<() => void>()

function theme(): Theme {
  const set = document.documentElement.dataset.theme
  return set === 'light' || set === 'dark' ? set : 'system'
}

const isDark = () => (theme() === 'system' ? deviceDark().matches : theme() === 'dark')

export function pickTheme(next: Theme) {
  if (next === 'system') delete document.documentElement.dataset.theme
  else document.documentElement.dataset.theme = next
  try {
    if (next === 'system') localStorage.removeItem(KEY)
    else localStorage.setItem(KEY, next)
  } catch {
    // No storage: the theme lasts as long as this page.
  }
  listeners.forEach((tell) => tell())
}

function subscribe(tell: () => void) {
  const device = deviceDark()
  listeners.add(tell)
  device.addEventListener('change', tell)
  return () => {
    listeners.delete(tell)
    device.removeEventListener('change', tell)
  }
}

/** What the reader picked. */
export const useTheme = () => useSyncExternalStore(subscribe, theme)
/** What is on the screen. */
export const useDark = () => useSyncExternalStore(subscribe, isDark)
