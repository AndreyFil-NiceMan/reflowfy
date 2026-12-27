// The demo's own code and data (demo.ts and what it imports), fetched only by a page that finds no
// API behind it: a deployment never asks for it.
export type Demo = typeof import('./demo')

let code: Demo | null = null

export async function loadDemo(): Promise<Demo> {
  code = await import('./demo')
  return code
}

/** Nothing is read from the demo before `showDemo` put its data on the screen. */
export const demo = (): Demo => code!

/** Stops the runs of the demo from moving on, if this page is one. */
export const stopDemo = () => code?.stopTicker()
