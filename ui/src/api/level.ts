import { useStore } from './state'

/** What of the console this deployment can answer. */
export function useLevel() {
  const level = useStore((s) => s.level)
  return { level, history: level !== 'live', telemetry: level === 'telemetry' }
}

/** Whether the API has said which level it is: until then "off" would be a guess. */
export const useLevelKnown = () => useStore((s) => s.source !== 'live' || s.history_asked)
