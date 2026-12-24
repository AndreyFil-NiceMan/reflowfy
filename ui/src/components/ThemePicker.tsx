import { pickTheme, THEMES, useTheme } from '../lib/theme'
import { Field, FieldDescription, FieldTitle } from '@/components/ui/field'
import { Segmented } from './controls'

/** Light, dark, or whatever the device is set to: applied at once and kept in this browser. */
export function ThemePicker() {
  const theme = useTheme()
  return (
    <Field>
      <FieldTitle id="theme">
        Theme
      </FieldTitle>
      <Segmented className="w-fit!" aria-labelledby="theme" value={theme} choices={THEMES.map(([value, label]) => ({ value, label }))} onChange={pickTheme} />
      <FieldDescription>This browser remembers it.</FieldDescription>
    </Field>
  )
}
