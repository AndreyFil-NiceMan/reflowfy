import { useState, type KeyboardEvent, type PointerEvent } from 'react'
import { Check } from 'lucide-react'
import { applyMainColor, DEFAULT_COLOR, forgetMainColor, hexToHsv, hsvToHex, parseHex, PRESETS, saveMainColor, savedMainColor, type Hsv } from '../lib/mainColor'
import { Button } from '@/components/ui/button'
import { Field, FieldDescription, FieldTitle } from '@/components/ui/field'
import { Input } from '@/components/ui/input'

const within01 = (n: number) => Math.min(1, Math.max(0, n))

/** The console's main color, picked freely: applied at once and kept in this browser. */
export function ColorPicker() {
  const [hex, setHex] = useState(savedMainColor)
  // Kept beside the hex, which loses the hue of a grey and of black.
  const [hsv, setHsv] = useState(() => hexToHsv(hex))
  const [typed, setTyped] = useState(hex)

  const change = (color: string, from: Hsv) => {
    setHex(color)
    setHsv(from)
    applyMainColor(color)
    saveMainColor(color)
  }
  const pick = (next: Hsv) => {
    const color = hsvToHex(next)
    setTyped(color)
    change(color, next)
  }
  const pickHex = (color: string) => change(color, hexToHsv(color))

  const onPointer = (e: PointerEvent<HTMLDivElement>) => {
    const box = e.currentTarget.getBoundingClientRect()
    pick({ h: hsv.h, s: within01((e.clientX - box.left) / box.width), v: within01(1 - (e.clientY - box.top) / box.height) })
  }
  const onKey = (e: KeyboardEvent) => {
    const step = e.shiftKey ? 0.1 : 0.01
    const move = { ArrowLeft: [-step, 0], ArrowRight: [step, 0], ArrowUp: [0, step], ArrowDown: [0, -step] }[e.key]
    if (!move) return
    e.preventDefault()
    pick({ h: hsv.h, s: within01(hsv.s + move[0]), v: within01(hsv.v + move[1]) })
  }

  return (
    <Field role="group" aria-labelledby="main-color">
      <FieldTitle id="main-color">
        Main color
      </FieldTitle>
      <div className="color-picker">
        <div
          className="color-area"
          role="slider"
          tabIndex={0}
          aria-label="Saturation and brightness"
          aria-valuemin={0}
          aria-valuemax={100}
          aria-valuenow={Math.round(hsv.s * 100)}
          aria-valuetext={`Saturation ${Math.round(hsv.s * 100)}%, brightness ${Math.round(hsv.v * 100)}%`}
          style={{ backgroundColor: hsvToHex({ h: hsv.h, s: 1, v: 1 }) }}
          onPointerDown={(e) => {
            e.currentTarget.setPointerCapture(e.pointerId)
            onPointer(e)
          }}
          onPointerMove={(e) => {
            if (e.currentTarget.hasPointerCapture(e.pointerId)) onPointer(e)
          }}
          onKeyDown={onKey}
        >
          <span className="color-thumb" style={{ left: `${hsv.s * 100}%`, top: `${100 - hsv.v * 100}%`, background: hex }} />
        </div>
        <input
          className="color-hue"
          type="range"
          min={0}
          max={359}
          aria-label="Hue"
          value={Math.round(hsv.h) % 360}
          onChange={(e) => pick({ ...hsv, h: Number(e.target.value) })}
        />
        <div className="color-row">
          <span className="color-now" style={{ background: hex }} aria-hidden="true" />
          <Input
            className="mono"
            aria-label="Color code"
            spellCheck={false}
            autoComplete="off"
            value={typed}
            aria-invalid={parseHex(typed) === null}
            onChange={(e) => {
              setTyped(e.target.value)
              const color = parseHex(e.target.value)
              if (color) pickHex(color)
            }}
            onBlur={() => setTyped(hex)}
          />
        </div>
        <div className="color-presets">
          {PRESETS.map((p) => (
            <button
              key={p.name}
              type="button"
              title={p.name}
              aria-label={p.name}
              aria-pressed={hex === p.hex}
              style={{ background: p.hex }}
              onClick={() => {
                setTyped(p.hex)
                pickHex(p.hex)
              }}
            >
              {hex === p.hex && <Check size={16} strokeWidth={3} aria-hidden="true" />}
            </button>
          ))}
        </div>
        <Button
          variant="outline"
          size="sm"
          className="justify-self-start"
          disabled={hex === DEFAULT_COLOR}
          onClick={() => {
            setTyped(DEFAULT_COLOR)
            pickHex(DEFAULT_COLOR)
            forgetMainColor()
          }}
        >
          Reset to default
        </Button>
      </div>
      <FieldDescription>
        For buttons, links and the current page. This browser remembers it. The colors of run and job states stay the same.
      </FieldDescription>
    </Field>
  )
}
