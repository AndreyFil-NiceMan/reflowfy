import { act, fireEvent, render, screen, within } from '@testing-library/react'
import { useState } from 'react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { Dialog, Drawer, ToastProvider, useToast } from '../../src/components/overlays'

function Toaster() {
  const toast = useToast()
  return (
    <>
      <button onClick={() => toast('ok', 'Saved')}>ok</button>
      <button onClick={() => toast('fail', 'Broke')}>fail</button>
    </>
  )
}

describe('toasts', () => {
  it('shows up to three, dismisses one, and expires them', () => {
    vi.useFakeTimers()
    try {
      render(
        <ToastProvider>
          <Toaster />
        </ToastProvider>,
      )
      const status = screen.getByRole('status')
      for (const n of [1, 2, 3, 4]) fireEvent.click(screen.getByRole('button', { name: n % 2 ? 'ok' : 'fail' }))
      expect(within(status).getAllByRole('button', { name: 'Dismiss' })).toHaveLength(3)

      fireEvent.click(within(status).getAllByRole('button', { name: 'Dismiss' })[0])
      expect(within(status).getAllByRole('button', { name: 'Dismiss' })).toHaveLength(2)

      act(() => vi.advanceTimersByTime(5_000))
      expect(status).toHaveTextContent('Broke')
      expect(status).not.toHaveTextContent('Saved')
      act(() => vi.advanceTimersByTime(3_000))
      expect(status).toBeEmptyDOMElement()
    } finally {
      vi.useRealTimers()
    }
  })

  it('does nothing outside a provider', () => {
    render(<Toaster />)
    fireEvent.click(screen.getByRole('button', { name: 'ok' }))
    expect(screen.queryByRole('status')).not.toBeInTheDocument()
  })
})

function Host({ kind }: { kind: 'dialog' | 'drawer' }) {
  const [open, setOpen] = useState(false)
  const [closed, setClosed] = useState(0)
  const onClose = () => {
    setOpen(false)
    setClosed((n) => n + 1)
  }
  return (
    <>
      <button onClick={() => setOpen(true)}>open</button>
      <span data-testid="closed">{closed}</span>
      {kind === 'dialog' ? (
        <Dialog open={open} onClose={onClose} title="Sure?" footer={<button onClick={onClose}>Done</button>}>
          <p>Body</p>
        </Dialog>
      ) : (
        <Drawer open={open} onClose={onClose} title="Job 1" sub="batch 2">
          <p>Details</p>
        </Drawer>
      )}
    </>
  )
}

describe('Dialog', () => {
  it('opens, renders title, body and footer, and closes by button, backdrop and Esc', () => {
    const { container } = render(<Host kind="dialog" />)
    const dlg = container.querySelector('dialog')!
    expect(dlg.open).toBe(false)
    expect(dlg).toBeEmptyDOMElement()

    fireEvent.click(screen.getByRole('button', { name: 'open' }))
    expect(dlg.open).toBe(true)
    expect(screen.getByRole('dialog', { name: 'Sure?' })).toHaveTextContent('Body')
    fireEvent.click(screen.getByRole('button', { name: 'Done' }))
    expect(dlg.open).toBe(false)

    fireEvent.click(screen.getByRole('button', { name: 'open' }))
    fireEvent.click(screen.getByText('Body'))
    expect(dlg.open).toBe(true)
    // Text selected from inside to outside: the browser clicks the dialog itself.
    fireEvent.mouseDown(screen.getByText('Body'))
    fireEvent.click(dlg)
    expect(dlg.open).toBe(true)
    fireEvent.mouseDown(dlg)
    fireEvent.click(dlg)
    expect(dlg.open).toBe(false)

    fireEvent.click(screen.getByRole('button', { name: 'open' }))
    fireEvent(dlg, new Event('close'))
    expect(screen.getByTestId('closed')).toHaveTextContent('3')
  })

  it('has no heading without a title', () => {
    const { container } = render(
      <Dialog open onClose={() => undefined}>
        <p>Only body</p>
      </Dialog>,
    )
    expect(container.querySelector('dialog')).not.toHaveAttribute('aria-labelledby')
    expect(screen.queryByRole('heading')).not.toBeInTheDocument()
  })
})

describe('Drawer', () => {
  it('shows a title and subtitle and closes by button and backdrop', () => {
    const { container } = render(<Host kind="drawer" />)
    const dlg = container.querySelector('dialog')!
    fireEvent.click(screen.getByRole('button', { name: 'open' }))
    expect(screen.getByRole('heading', { name: 'Job 1' })).toBeInTheDocument()
    expect(screen.getByText('batch 2')).toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: 'Close' }))
    expect(dlg.open).toBe(false)

    fireEvent.click(screen.getByRole('button', { name: 'open' }))
    fireEvent.click(screen.getByText('Details'))
    expect(dlg.open).toBe(true)
    fireEvent.mouseDown(dlg)
    fireEvent.click(dlg)
    expect(dlg.open).toBe(false)
  })

  it('leaves the subtitle out when there is none', () => {
    render(
      <Drawer open onClose={() => undefined} title="T">
        x
      </Drawer>,
    )
    expect(screen.getByRole('heading', { name: 'T' }).nextSibling).toBeNull()
  })
})

describe('the width of the drawer', () => {
  const KEY = 'reflowfy.drawer'
  const saved = () => JSON.parse(localStorage.getItem(KEY)!) as unknown
  const handle = () => screen.getByRole('separator', { name: 'Resize panel' })
  const drawer = () => screen.getByRole('dialog')
  const press = (key: string, shiftKey = false) => fireEvent.keyDown(handle(), { key, shiftKey })
  const now = () => Number(handle().getAttribute('aria-valuenow'))
  const windowOf = (width: number) =>
    act(() => {
      window.innerWidth = width
      window.dispatchEvent(new Event('resize'))
    })
  const show = () => {
    const shown = render(<Host kind="drawer" />)
    fireEvent.click(screen.getByRole('button', { name: 'open' }))
    return shown
  }

  // jsdom captures no pointer; a browser ends the capture itself when the button is released.
  const capture = vi.fn()
  beforeEach(() => {
    capture.mockClear()
    HTMLElement.prototype.setPointerCapture = capture
    window.innerWidth = 1280
  })
  afterEach(() => {
    window.innerWidth = 1024
  })
  const down = (x: number, button = 0) => fireEvent.pointerDown(handle(), { clientX: x, button, pointerId: 1 })
  const move = (x: number) => fireEvent.pointerMove(handle(), { clientX: x, pointerId: 1 })
  const release = () => fireEvent.lostPointerCapture(handle(), { pointerId: 1 })

  it('opens at 720 px with the focus on Close', () => {
    show()
    expect(handle()).toHaveAttribute('aria-orientation', 'vertical')
    expect(handle()).toHaveAttribute('aria-valuemin', '400')
    expect(handle()).toHaveAttribute('aria-valuemax', '1216')
    expect(now()).toBe(720)
    expect(drawer().style.width).toBe('720px')
    expect(screen.getByRole('button', { name: 'Close' })).toHaveFocus()
    expect(localStorage.getItem(KEY)).toBeNull()
  })

  it('follows the arrow keys, further with Shift, and stops at both ends', () => {
    show()
    press('ArrowLeft')
    expect(now()).toBe(740)
    press('ArrowRight', true)
    expect(now()).toBe(640)
    press('Home')
    press('ArrowRight')
    expect(now()).toBe(400)
    press('End')
    press('ArrowLeft', true)
    expect(now()).toBe(1216)
    expect(fireEvent.keyDown(handle(), { key: 'Tab' })).toBe(true)
    expect(now()).toBe(1216)
    expect(saved()).toEqual({ width: 1216, expanded: false })
  })

  it('is held in by a small window without forgetting the width chosen', () => {
    localStorage.setItem(KEY, JSON.stringify({ width: 1100, expanded: false }))
    show()
    windowOf(900)
    expect(now()).toBe(836)
    expect(handle()).toHaveAttribute('aria-valuemax', '836')
    windowOf(1280)
    expect(now()).toBe(1100)
    expect(saved()).toEqual({ width: 1100, expanded: false })
  })

  it('is the same in the next drawer, also one already on the page', () => {
    render(
      <>
        <Host kind="drawer" />
        <Host kind="drawer" />
      </>,
    )
    const [first, second] = screen.getAllByRole('button', { name: 'open' })
    fireEvent.click(first)
    press('ArrowLeft', true)
    fireEvent.click(screen.getByRole('button', { name: 'Close' }))
    fireEvent.click(second)
    expect(now()).toBe(820)
  })

  it('expands to nearly the window and restores the width chosen', () => {
    show()
    press('ArrowLeft')
    fireEvent.click(screen.getByRole('button', { name: 'Expand panel' }))
    expect(now()).toBe(1216)
    expect(saved()).toEqual({ width: 740, expanded: true })
    windowOf(1600)
    expect(now()).toBe(1536)
    fireEvent.click(screen.getByRole('button', { name: 'Restore panel width' }))
    expect(now()).toBe(740)
  })

  it('is dragged by its edge without rendering what is in it, and stays open', () => {
    const renders = vi.fn()
    const Content = () => {
      renders()
      return <p>Details</p>
    }
    const onClose = vi.fn()
    render(
      <Drawer open onClose={onClose} title="T">
        <Content />
      </Drawer>,
    )
    renders.mockClear()
    down(560)
    expect(capture).toHaveBeenCalledWith(1)
    move(460)
    expect(drawer().style.width).toBe('820px')
    expect(drawer()).toHaveAttribute('data-resizing')
    expect(localStorage.getItem(KEY)).toBeNull()
    move(-500)
    expect(drawer().style.width).toBe('1216px')
    move(360)
    release()
    fireEvent.click(drawer()) // where some browsers send the click of a press that ended elsewhere
    expect(onClose).not.toHaveBeenCalled()
    expect(renders).not.toHaveBeenCalled()
    expect(drawer()).not.toHaveAttribute('data-resizing')
    expect(now()).toBe(920)
    expect(saved()).toEqual({ width: 920, expanded: false })

    move(100)
    expect(now()).toBe(920)
    fireEvent.doubleClick(handle())
    expect(now()).toBe(720)
    expect(drawer().style.width).toBe('720px')
  })

  it('takes no width from a press that does not move, or from another button', () => {
    show()
    down(560)
    move(560)
    release()
    down(560, 2)
    move(300)
    expect(now()).toBe(720)
    expect(localStorage.getItem(KEY)).toBeNull()
  })

  it('keeps the width reached when it is closed in the middle of a drag', () => {
    const { container } = show()
    down(560)
    move(460)
    fireEvent(container.querySelector('dialog')!, new Event('close'))
    fireEvent.click(screen.getByRole('button', { name: 'open' }))
    expect(now()).toBe(820)
  })

  it.each(['not json', 'null', '7', '{"width":"wide"}', '{"width":null,"expanded":true}'])('ignores %s in the storage', (rubbish) => {
    localStorage.setItem(KEY, rubbish)
    show()
    expect(now()).toBe(720)
  })

  it('works, and remembers for the page, when the storage throws', () => {
    vi.spyOn(Storage.prototype, 'getItem').mockImplementation(() => {
      throw new Error('denied')
    })
    const setItem = vi.spyOn(Storage.prototype, 'setItem').mockImplementation(() => {
      throw new Error('denied')
    })
    show()
    press('ArrowLeft')
    expect(setItem).toHaveBeenCalled()
    fireEvent.click(screen.getByRole('button', { name: 'Close' }))
    fireEvent.click(screen.getByRole('button', { name: 'open' }))
    expect(now()).toBe(740)
  })
})
