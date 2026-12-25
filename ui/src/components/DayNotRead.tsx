import { useStore } from '../api/store'

/** Said beside `what` when it could not be read; `again`: what is on the screen is an earlier
 * answer. With the manager down the bar at the top of the page says so already. */
export function DayNotRead({ what, error, again }: { what: string; error: string | null; again: boolean }) {
  const down = useStore((s) => s.poll_error !== null)
  if (!error || down) return null
  return (
    <p className="fail-text" role="alert" style={{ fontSize: 13, padding: '8px 16px', margin: 0 }}>
      {what} could not be read{again && ' again'}: {error}
    </p>
  )
}
