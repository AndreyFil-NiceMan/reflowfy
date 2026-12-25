import { useState, type FormEvent } from 'react'
import { useNavigate, useSearchParams } from 'react-router-dom'
import { Eye, EyeOff, KeyRound } from 'lucide-react'
import { TOKEN_KEY } from '../api/client'
import { refusal, signIn, useStore } from '../api/store'
import { Logo } from '../components/bits'
import { Field, FieldDescription, FieldError, FieldLabel } from '@/components/ui/field'
import { Card } from '@/components/ui/card'
import { Input } from '@/components/ui/input'
import { Button } from '@/components/ui/button'

/**
 * One token for the whole console (D15): REFLOWFY_API_TOKEN, entered once per tab and kept in
 * sessionStorage, which the browser clears when the tab closes. The page is served by the api,
 * so there is no URL to enter. The token is checked with GET /config before it is kept; the mock
 * (no API behind the page) accepts any non-empty token.
 */
export function SignIn() {
  const navigate = useNavigate()
  const [search] = useSearchParams()
  // Where the reader was going when the API asked for a token.
  const asked = search.get('to') ?? '/'
  const to = /^\/(?!\/|sign-in)/.test(asked) ? asked : '/'
  const [token, setToken] = useState('')
  const [show, setShow] = useState(false)
  const [error, setError] = useState('')
  const [busy, setBusy] = useState(false)
  const source = useStore((s) => s.source)
  const config = useStore((s) => s.config)

  const submit = (e: FormEvent) => {
    e.preventDefault()
    if (!token.trim()) {
      setError('Enter the API token. Ask whoever deployed Reflowfy: it is REFLOWFY_API_TOKEN on the api.')
      return
    }
    setBusy(true)
    if (source === 'mock') {
      sessionStorage.setItem(TOKEN_KEY, 'mock')
      navigate(to, { replace: true })
      return
    }
    signIn(token.trim()).then(
      // In place of the form, so Back does not ask for the token again.
      () => navigate(to, { replace: true }),
      (err: unknown) => {
        setBusy(false)
        setError(refusal(err))
      },
    )
  }

  return (
    <main className="signin">
      <Card render={<form noValidate />} className="w-[400px] gap-5 px-6 py-6" onSubmit={submit}>
        <div className="flex items-center gap-2 text-lg font-semibold tracking-tight">
          <Logo />
          Reflowfy
        </div>
        <div>
          <h1 className="text-xl font-semibold">Sign in</h1>
          <p className="mt-1 text-sm text-muted-foreground">{source === 'mock' ? 'Demo data: no API behind this page' : `reflowfy-api${config ? ` ${config.version}` : ''}`}</p>
        </div>
        <Field>
          <FieldLabel htmlFor="token">API token</FieldLabel>
          <div style={{ display: 'flex', gap: 8 }}>
            <Input
              id="token"
              className="mono"
              type={show ? 'text' : 'password'}
              autoComplete="off"
              autoFocus
              value={token}
              aria-invalid={Boolean(error)}
              aria-describedby="token-hint"
              onChange={(e) => {
                setToken(e.target.value)
                setError('')
              }}
            />
            <Button type="button" variant="outline" size="icon" aria-label={show ? 'Hide token' : 'Show token'} onClick={() => setShow((s) => !s)}>
              {show ? <EyeOff /> : <Eye />}
            </Button>
          </div>
          {error ? (
            <FieldError id="token-hint">
              {error}
            </FieldError>
          ) : (
            <FieldDescription id="token-hint">
              Kept in this tab only and cleared when you close it. Sent as Authorization: Bearer.
            </FieldDescription>
          )}
        </Field>
        <Button type="submit" size="lg" disabled={busy}>
          <KeyRound /> {busy ? 'Checking…' : 'Sign in'}
        </Button>
      </Card>
    </main>
  )
}
