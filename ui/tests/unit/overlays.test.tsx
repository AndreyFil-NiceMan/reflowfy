import { act, fireEvent, render, screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { useState } from 'react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { Dialog, Drawer, ToastProvider, useToast, useUnsaved } from '../../src/components/overlays'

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
  it('shows up to three, dismisses one, and expires them', async () => {
    vi.useFakeTimers()
    try {
      render(
        <ToastProvider>
          <Toaster />
        </ToastProvider>,
      )
      const status = screen.getByRole('region', { name: 'Notifications' })
      // One over the limit stays in the page, faded out.
      const shown = () => [...status.querySelectorAll<HTMLElement>('[data-slot=toast]:not([data-limited], [data-ending-style])')]
      for (const n of [1, 2, 3, 4]) fireEvent.click(screen.getByRole('button', { name: n % 2 ? 'ok' : 'fail' }))
      expect(shown()).toHaveLength(3)

      const dismissed = shown()[0]
      // Hidden from a screen reader until the list is entered; the message itself is announced.
      fireEvent.click(within(dismissed).getByLabelText('Dismiss'))
      await act(() => vi.advanceTimersByTimeAsync(100))
      expect(dismissed).not.toBeInTheDocument()

      await act(() => vi.advanceTimersByTimeAsync(5_000))
      expect(status).toHaveTextContent('Broke')
      expect(status).not.toHaveTextContent('Saved')
      await act(() => vi.advanceTimersByTimeAsync(3_000))
      expect(shown()).toHaveLength(0)
      expect(status).not.toHaveTextContent('Broke')
    } finally {
      vi.useRealTimers()
    }
  })

  it('does nothing outside a provider', () => {
    render(<Toaster />)
    fireEvent.click(screen.getByRole('button', { name: 'ok' }))
    expect(screen.queryByText('Saved')).not.toBeInTheDocument()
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

/** Of the one opened last. */
const backdrop = () => [...document.querySelectorAll<HTMLElement>('[data-slot=dialog-overlay], [data-slot=sheet-overlay]')].at(-1)!
const gone = () => waitFor(() => expect(screen.queryByRole('dialog')).toBeNull())

describe('Dialog', () => {
  it('opens, renders title, body and footer, and closes by button, backdrop and Esc', async () => {
    const user = userEvent.setup()
    render(<Host kind="dialog" />)
    expect(screen.queryByText('Body')).toBeNull()

    await user.click(screen.getByRole('button', { name: 'open' }))
    expect(screen.getByRole('dialog', { name: 'Sure?' })).toHaveTextContent('Body')
    await user.click(screen.getByRole('button', { name: 'Done' }))
    await gone()

    await user.click(screen.getByRole('button', { name: 'open' }))
    await user.click(screen.getByText('Body'))
    expect(screen.getByRole('dialog')).toBeInTheDocument()
    // Text selected from inside to outside.
    await user.pointer([{ keys: '[MouseLeft>]', target: screen.getByText('Body') }, { target: backdrop() }, { keys: '[/MouseLeft]' }])
    expect(screen.getByRole('dialog')).toBeInTheDocument()
    expect(screen.getByTestId('closed')).toHaveTextContent('1')
    await user.click(backdrop())
    await gone()

    await user.click(screen.getByRole('button', { name: 'open' }))
    await user.keyboard('{Escape}')
    await gone()
    expect(screen.getByTestId('closed')).toHaveTextContent('3')
  })
})

describe('Drawer', () => {
  it('shows a title and subtitle and closes by button and backdrop', async () => {
    const user = userEvent.setup()
    render(<Host kind="drawer" />)
    await user.click(screen.getByRole('button', { name: 'open' }))
    expect(screen.getByRole('heading', { name: 'Job 1' })).toBeInTheDocument()
    expect(screen.getByText('batch 2')).toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: 'Close' }))
    await gone()

    await user.click(screen.getByRole('button', { name: 'open' }))
    await user.click(screen.getByText('Details'))
    expect(screen.getByRole('dialog')).toBeInTheDocument()
    await user.click(backdrop())
    await gone()
  })

  it('leaves the subtitle out when there is none', () => {
    render(
      <Drawer open onClose={() => undefined} title="T">
        x
      </Drawer>,
    )
    expect(screen.getByRole('dialog', { name: 'T' }).querySelector('[data-slot=sheet-description]')).toBeNull()
  })
})

function Form() {
  const [text, setText] = useState('')
  useUnsaved(text !== '')
  return <input aria-label="name" value={text} onChange={(e) => setText(e.target.value)} />
}

describe('a form in the drawer', () => {
  const question = () => screen.queryByRole('dialog', { name: 'Discard what you typed?' })
  const ways: [string, (user: ReturnType<typeof userEvent.setup>) => Promise<void>][] = [
    ['Close', (user) => user.click(screen.getByRole('button', { name: 'Close' }))],
    ['Esc', (user) => user.keyboard('{Escape}')],
    ['a click beside it', (user) => user.click(backdrop())],
  ]

  it.each(ways)('is asked about before %s discards what was typed', async (_, leave) => {
    const user = userEvent.setup()
    const onClose = vi.fn()
    render(
      <Drawer open onClose={onClose} title="T">
        <Form />
      </Drawer>,
    )
    await user.type(screen.getByLabelText('name'), 'x')
    await leave(user)
    expect(onClose).not.toHaveBeenCalled()
    expect(question()).toBeInTheDocument()

    // Esc answers the question only.
    await user.keyboard('{Escape}')
    await waitFor(() => expect(question()).toBeNull())
    expect(screen.getByLabelText('name')).toHaveValue('x')
    expect(onClose).not.toHaveBeenCalled()

    await leave(user)
    await user.click(screen.getByRole('button', { name: 'Discard' }))
    expect(onClose).toHaveBeenCalledTimes(1)
  })

  it.each(ways)('closes at once by %s with nothing typed', async (_, leave) => {
    const user = userEvent.setup()
    const onClose = vi.fn()
    render(
      <Drawer open onClose={onClose} title="T">
        <Form />
      </Drawer>,
    )
    await user.type(screen.getByLabelText('name'), 'x{Backspace}')
    await leave(user)
    expect(onClose).toHaveBeenCalledTimes(1)
    expect(question()).toBeNull()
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

  it('opens at 720 px with the focus on Close', async () => {
    show()
    expect(handle()).toHaveAttribute('aria-orientation', 'vertical')
    expect(handle()).toHaveAttribute('aria-valuemin', '400')
    expect(handle()).toHaveAttribute('aria-valuemax', '1216')
    expect(now()).toBe(720)
    expect(drawer().style.width).toBe('720px')
    await waitFor(() => expect(screen.getByRole('button', { name: 'Close' })).toHaveFocus())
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

  it('keeps the width reached when it is closed in the middle of a drag', async () => {
    show()
    down(560)
    move(460)
    fireEvent.keyDown(drawer(), { key: 'Escape' })
    await gone()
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

describe('a drawer opened from another', () => {
  function Pair({ form = false, onClosed = () => undefined }: { form?: boolean; onClosed?: () => void }) {
    const [run, setRun] = useState(true)
    const [job, setJob] = useState(false)
    return (
      <Drawer
        open={run}
        onClose={() => {
          setRun(false)
          onClosed()
        }}
        title="Run 7"
      >
        {form && <Form />}
        <button onClick={() => setJob(true)}>open job</button>
        <Drawer open={job} onClose={() => setJob(false)} title="Job 1">
          x
        </Drawer>
      </Drawer>
    )
  }
  // Not by its name: what is hidden has none.
  const run = () => document.querySelector<HTMLElement>('[data-slot=sheet-content]')
  const job = () => screen.queryByRole('dialog', { name: 'Job 1' })
  const openJob = async (user: ReturnType<typeof userEvent.setup>) => {
    await user.click(screen.getByRole('button', { name: 'open job' }))
    await waitFor(() => expect(job()).toBeInTheDocument())
  }

  it.each([
    ['Back', (user: ReturnType<typeof userEvent.setup>) => user.click(screen.getByRole('button', { name: 'Back to Run 7' }))],
    ['Esc', (user: ReturnType<typeof userEvent.setup>) => user.keyboard('{Escape}')],
  ])('replaces it at the same width, and %s returns to it as it was left', async (_, back) => {
    const user = userEvent.setup()
    render(<Pair form />)
    expect(screen.queryByRole('button', { name: /^Back/ })).toBeNull()
    await user.type(screen.getByLabelText('name'), 'eu')
    await openJob(user)
    expect(run()).toHaveClass('invisible')
    expect(job()!.style.width).toBe(run()!.style.width)
    await waitFor(() => expect(screen.getByRole('button', { name: 'Back to Run 7' })).toHaveFocus())

    await back(user)
    await waitFor(() => expect(job()).toBeNull())
    expect(run()).not.toHaveClass('invisible')
    expect(screen.getByLabelText('name')).toHaveValue('eu')
    await waitFor(() => expect(screen.getByRole('button', { name: 'open job' })).toHaveFocus())
  })

  const all: [string, (user: ReturnType<typeof userEvent.setup>) => Promise<void>][] = [
    ['Close', (user) => user.click(screen.getByRole('button', { name: 'Close' }))],
    ['a click beside it', (user) => user.click(backdrop())],
  ]
  it.each(all)('is closed together with it by %s, which does not show again', async (_, close) => {
    const user = userEvent.setup()
    render(<Pair />)
    await openJob(user)
    const under = run()!
    await close(user)
    expect(under).toHaveClass('invisible')
    await gone()
  })

  it.each(all)('asks before %s discards what was typed in the first', async (_, close) => {
    const user = userEvent.setup()
    const onClosed = vi.fn()
    render(<Pair form onClosed={onClosed} />)
    await user.type(screen.getByLabelText('name'), 'eu')
    await openJob(user)
    await close(user)
    await user.click(screen.getByRole('button', { name: 'Keep editing' }))
    await waitFor(() => expect(screen.queryByText('Discard what you typed?')).toBeNull())
    expect(job()).toBeInTheDocument()
    expect(onClosed).not.toHaveBeenCalled()

    await close(user)
    await user.click(screen.getByRole('button', { name: 'Discard' }))
    await gone()
    expect(onClosed).toHaveBeenCalledTimes(1)
  })
})
