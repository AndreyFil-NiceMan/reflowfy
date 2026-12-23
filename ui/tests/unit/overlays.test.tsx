import { act, fireEvent, render, screen, within } from '@testing-library/react'
import { useState } from 'react'
import { describe, expect, it, vi } from 'vitest'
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
