// What is painted of a bar (`.flow`, `.capacity-track`), read from a picture of it.
import type { Locator } from '@playwright/test'

/** Along the middle of the bar, from its first pixel: the class of the part whose colour each pixel
 * is, or `other` (the track, two colours mixed, the page beyond the bar's end). */
export async function painted(bar: Locator): Promise<string[]> {
  const parts = await bar.locator(':scope > *').evaluateAll((all) => all.map((part) => ({ name: part.className, colour: getComputedStyle(part).backgroundColor })))
  // The picture starts at the whole pixel before the bar, which is drawn from the nearest one.
  const first = await bar.evaluate((b) => Math.round(b.getBoundingClientRect().left) - Math.floor(b.getBoundingClientRect().left))
  const png = (await bar.screenshot()).toString('base64')
  // Another page reads it: the console's policy lets no picture of the test be drawn in its own.
  const reader = await bar.page().context().newPage()
  const row = await reader.evaluate(
    async ({ png, parts }) => {
      const image = await createImageBitmap(await (await fetch(`data:image/png;base64,${png}`)).blob())
      const canvas = new OffscreenCanvas(image.width, image.height).getContext('2d')!
      const pixel = (x: number, y: number) => [...canvas.getImageData(x, y, 1, 1).data].slice(0, 3)
      const solid = parts.map(({ name, colour }) => {
        canvas.fillStyle = colour
        canvas.fillRect(0, 0, 1, 1)
        return { name, rgb: pixel(0, 0) }
      })
      canvas.drawImage(image, 0, 0)
      // The round ends let a little of the page through.
      return Array.from({ length: image.width }, (_, x) => pixel(x, Math.floor(image.height / 2))).map(
        (p) => solid.find(({ rgb }) => rgb.every((v, i) => Math.abs(v - p[i]) <= 20))?.name ?? 'other',
      )
    },
    { png, parts },
  )
  await reader.close()
  return row.slice(first)
}
