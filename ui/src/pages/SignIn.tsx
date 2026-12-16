import { useState, type FormEvent } from 'react'
import { useNavigate } from 'react-router-dom'
import { Eye, EyeOff, KeyRound } from 'lucide-react'

/**
 * One token for the whole console (D15): REFLOWFY_API_TOKEN, entered once per tab and kept in
 * sessionStorage, which the browser clears when the tab closes. The page is served by the api,
 * so there is no URL to enter. The mock accepts any non-empty token.
 */
export function SignIn() {
  const navigate = useNavigate()
  const [token, setToken] = useState('')
  const [show, setShow] = useState(false)
  const [error, setError] = useState('')
  const [busy, setBusy] = useState(false)

  const submit = (e: FormEvent) => {
    e.preventDefault()
    if (!token.trim()) {
      setError('Enter the API token. Ask whoever deployed Reflowfy: it is REFLOWFY_API_TOKEN on the api.')
      return
    }
    setBusy(true)
    window.setTimeout(() => {
      sessionStorage.setItem('reflowfy.token', 'mock')
      navigate('/')
    }, 500)
  }

  return (
    <main className="signin">
      <form className="signin-card" onSubmit={submit} noValidate>
        <div className="rail-brand" style={{ padding: 0 }}>
          <span className="wordmark-mark" aria-hidden="true" />
          <span className="wordmark">Reflowfy</span>
        </div>
        <div>
          <h1>Sign in</h1>
          <p>production-eu · reflowfy-api 1.1.14</p>
        </div>
        <div className="field">
          <label htmlFor="token">API token</label>
          <div style={{ display: 'flex', gap: 8 }}>
            <input
              id="token"
              className="input mono"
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
            <button type="button" className="btn btn-icon" aria-label={show ? 'Hide token' : 'Show token'} onClick={() => setShow((s) => !s)}>
              {show ? <EyeOff size={16} /> : <Eye size={16} />}
            </button>
          </div>
          {error ? (
            <span className="err" id="token-hint">
              {error}
            </span>
          ) : (
            <span className="hint" id="token-hint">
              Kept in this tab only and cleared when you close it. Sent as Authorization: Bearer.
            </span>
          )}
        </div>
        <button type="submit" className="btn btn-primary" style={{ height: 40 }} disabled={busy}>
          <KeyRound size={15} /> {busy ? 'Checking…' : 'Sign in'}
        </button>
      </form>
    </main>
  )
}
