import { StrictMode } from 'react'
import { createRoot } from 'react-dom/client'
import { CSPProvider } from '@base-ui/react/csp-provider'
import './index.css'
import { App } from './App'
import { applyMainColor, savedMainColor } from './lib/mainColor'

applyMainColor(savedMainColor())

createRoot(document.getElementById('root')!).render(
  <StrictMode>
    {/* The API serves the console with `style-src 'self'`: Base UI must add no <style> of its own. */}
    <CSPProvider disableStyleElements>
      <App />
    </CSPProvider>
  </StrictMode>,
)
