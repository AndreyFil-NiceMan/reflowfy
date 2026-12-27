import '@testing-library/jest-dom/vitest'
import { cleanup } from '@testing-library/react'
import { afterEach, vi } from 'vitest'

// jsdom has no layout or clipboard: the pieces the console touches.
Object.defineProperty(window, 'matchMedia', {
  configurable: true,
  value: (query: string) => ({
    matches: false,
    media: query,
    onchange: null,
    addEventListener: () => undefined,
    removeEventListener: () => undefined,
    addListener: () => undefined,
    removeListener: () => undefined,
    dispatchEvent: () => false,
  }),
})
Object.defineProperty(navigator, 'clipboard', {
  configurable: true,
  value: { writeText: vi.fn(() => Promise.resolve()) },
})
for (const name of ['ResizeObserver', 'IntersectionObserver'] as const) {
  if (name in window) continue
  ;(window as unknown as Record<string, unknown>)[name] = class {
    observe() {}
    unobserve() {}
    disconnect() {}
  }
}
// Over at once.
if (!HTMLElement.prototype.animate) HTMLElement.prototype.animate = () => ({ cancel: () => undefined, effect: null }) as unknown as Animation
if (!HTMLElement.prototype.scrollIntoView) HTMLElement.prototype.scrollIntoView = () => undefined
if (!HTMLDialogElement.prototype.showModal) {
  HTMLDialogElement.prototype.showModal = function (this: HTMLDialogElement) {
    this.open = true
  }
  HTMLDialogElement.prototype.close = function (this: HTMLDialogElement) {
    this.open = false
  }
}

afterEach(() => {
  cleanup()
  sessionStorage.clear()
  localStorage.clear()
  location.hash = ''
})
