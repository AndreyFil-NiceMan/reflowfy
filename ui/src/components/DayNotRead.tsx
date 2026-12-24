import { useStore } from '../api/store'

/** Whether there is no answer about the last 24 hours to show at all: the runs in hand are not
 * those hours, so their sums must not stand in for it. */
export const useNoDay = () => useStore((s) => s.day === null && s.day_error !== null)

/** Said beside the last 24 hours when they could not be read again: they are an earlier answer.
 * With the manager down the bar at the top of the page says so already. */
export function DayNotRead() {
  const error = useStore((s) => (s.poll_error ? null : s.day_error))
  const read = useStore((s) => s.day !== null)
  if (!error) return null
  return (
    <p className="fail-text" role="alert" style={{ fontSize: 13, padding: '8px 16px', margin: 0 }}>
      The last 24 hours could not be read{read && ' again'}: {error}
    </p>
  )
}
