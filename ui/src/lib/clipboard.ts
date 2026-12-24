/** Copies `text`, and says whether it was copied.
 *
 * Browsers give `navigator.clipboard` only to pages on https or localhost, and the console is
 * often served over plain http. There the browser's own copy command is used, on a field that
 * holds the text for a moment. `near` is where the field goes: under an open dialog the rest of
 * the page is inert, and a field there cannot be selected. */
export async function copyText(text: string, near: Element): Promise<boolean> {
  if (navigator.clipboard) {
    try {
      await navigator.clipboard.writeText(text)
      return true
    } catch {
      // Refused (a permission, a frame): the copy command may still be allowed.
    }
  }
  return copyWithCommand(text, near.closest('dialog') ?? document.body)
}

function copyWithCommand(text: string, parent: Element): boolean {
  const focused = document.activeElement
  const field = document.createElement('textarea')
  field.value = text
  field.readOnly = true // no keyboard on a phone
  field.setAttribute('aria-hidden', 'true')
  // 16px: a smaller field makes an iPhone zoom in.
  Object.assign(field.style, { position: 'fixed', top: '0', left: '0', opacity: '0', fontSize: '16px' })
  parent.append(field)
  try {
    field.focus({ preventScroll: true })
    field.setSelectionRange(0, text.length)
    return document.execCommand('copy')
  } catch {
    return false
  } finally {
    field.remove()
    if (focused instanceof HTMLElement) focused.focus({ preventScroll: true })
  }
}
