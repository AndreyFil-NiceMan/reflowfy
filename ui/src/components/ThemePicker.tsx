import { pickTheme, THEMES, useTheme } from '../lib/theme'

/** Light, dark, or whatever the device is set to: applied at once and kept in this browser. */
export function ThemePicker() {
  const theme = useTheme()
  return (
    <div className="field">
      <span className="label" id="theme">
        Theme
      </span>
      <div className="segmented" role="group" aria-labelledby="theme">
        {THEMES.map(([id, label]) => (
          <button key={id} type="button" aria-pressed={theme === id} onClick={() => pickTheme(id)}>
            {label}
          </button>
        ))}
      </div>
      <span className="hint">This browser remembers it.</span>
    </div>
  )
}
