import { useState, type ComponentProps } from 'react'
import { Eye, EyeOff } from 'lucide-react'
import { Button } from '@/components/ui/button'
import { Input } from '@/components/ui/input'

/** A box for the API token, hidden until its eye is pressed. */
export function TokenInput(props: ComponentProps<typeof Input>) {
  const [show, setShow] = useState(false)
  return (
    <div style={{ display: 'flex', gap: 8 }}>
      <Input className="mono" type={show ? 'text' : 'password'} autoComplete="off" {...props} />
      <Button type="button" variant="outline" size="icon" aria-label={show ? 'Hide token' : 'Show token'} onClick={() => setShow((s) => !s)}>
        {show ? <EyeOff /> : <Eye />}
      </Button>
    </div>
  )
}
