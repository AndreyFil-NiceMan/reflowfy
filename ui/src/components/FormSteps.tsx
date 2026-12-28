// A form of a few steps, one open at a time: Archaeologist's, and the one that starts a run.
import type { ReactNode, RefObject } from 'react'
import { flushSync } from 'react-dom'
import { Check, Pencil } from 'lucide-react'
import { Button } from '@/components/ui/button'

export interface FormStep {
  name: string
  /** What was chosen in it, once it is done. */
  said: string
  body: ReactNode
  /** The name the guide points at it by. */
  guide?: string
  /** The id of what its Change button is about. */
  about?: string
}

type List = RefObject<HTMLOListElement | null>

export function FormSteps({ steps, at, busy, list, onChange }: { steps: FormStep[]; at: number; busy: boolean; list: List; onChange: (step: number) => void }) {
  return (
    <ol className="arch-steps" ref={list}>
      {steps.map((s, i) => {
        const state = i < at ? 'done' : i === at ? 'now' : 'next'
        return (
          <li key={s.name} data-guide={s.guide} data-state={state} aria-current={state === 'now' ? 'step' : undefined}>
            <span className="arch-dot" aria-hidden="true">
              {state === 'done' ? <Check size={14} /> : i + 1}
            </span>
            <div className="arch-step">
              <div className="arch-step-head">
                <h3>{s.name}</h3>
                {state === 'done' && (
                  <Button type="button" variant="outline" size="sm" aria-label={`Change: ${s.name}`} aria-describedby={s.about} disabled={busy} onClick={() => onChange(i)}>
                    <Pencil /> Change
                  </Button>
                )}
              </div>
              {state === 'done' && <p className="mono arch-said">{s.said}</p>}
              {state === 'now' && <div className="arch-form">{s.body}</div>}
            </div>
          </li>
        )
      })}
    </ol>
  )
}

/** Opens a step with `open` and gives its first field or button; null when it has none. */
export function openStep(list: List, open: () => void): HTMLElement | null {
  flushSync(open)
  return list.current?.querySelector<HTMLElement>('.arch-form :is(input, textarea, button)') ?? null
}
