// Before the first paint: a chosen light or dark theme, so that a page does not flash the other one.
// A file of its own because the API's Content-Security-Policy refuses inline scripts. The rest is in
// src/lib/theme.ts.
try {
  const theme = localStorage.getItem('reflowfy.theme')
  if (theme === 'light' || theme === 'dark') document.documentElement.dataset.theme = theme
} catch {
  // No storage: the theme of the device.
}
