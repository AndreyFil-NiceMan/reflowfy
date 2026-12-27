import { useStore } from './state'

/** What of the console this deployment can answer. */
export function useLevel() {
  const level = useStore((s) => s.level)
  return { level, history: level !== 'live', telemetry: level === 'telemetry' }
}
