// Parts of the console whose code is fetched apart from the first page's. Each is asked for when it
// is shown, or before (`load`), when the browser has nothing else to do. Not React's `lazy`: that
// shows what waits for at least 300 ms, also when the code is there at once.
import { useCallback, useEffect, useRef, useState, useSyncExternalStore, type ComponentType, type ReactNode } from 'react'
import { Empty } from './bits'
import { takeNewVersion } from '../lib/newVersion'
import { Button } from '@/components/ui/button'

export interface Part<P> {
  /** Fetch its code, once. Rejects when it cannot be had, and then asks anew the next time. */
  load: () => Promise<void>
  code: () => ComponentType<P> | null
  watch: (changed: () => void) => () => void
}

export function part<P>(get: () => Promise<ComponentType<P>>): Part<P> {
  let code: ComponentType<P> | null = null
  const watching = new Set<() => void>()
  return {
    load: async () => {
      if (code) return
      code = await get()
      watching.forEach((changed) => changed())
    },
    code: () => code,
    watch: (changed) => {
      watching.add(changed)
      return () => watching.delete(changed)
    },
  }
}

interface LaterProps<P> {
  of: Part<P>
  /** What the part itself is given. */
  with: P
  /** Whether the reader is to see it now; false: it is there once something else fetched it. */
  wanted?: boolean
  /** In its place until its code is there. */
  waiting?: ReactNode
  /** Around the message that it could not be fetched. */
  frame?: (message: ReactNode) => ReactNode
}

export function Later<P extends object>({ of, with: props, wanted = true, waiting = null, frame = (message) => message }: LaterProps<P>) {
  const Code = useSyncExternalStore(of.watch, of.code)
  const [failed, setFailed] = useState(false)
  // This showing of the part. The router gives the next page the same `Later`, for another part.
  const showing = useRef<object | null>(null)
  const get = useCallback(
    (asked: boolean) => {
      const mine = showing.current
      const here = () => showing.current === mine
      setFailed(false)
      of.load().catch(async () => {
        if (!(await takeNewVersion(asked, here)) && here()) setFailed(true)
      })
    },
    [of],
  )
  useEffect(() => {
    if (!wanted) return
    showing.current = {}
    get(false)
    return () => void (showing.current = null)
  }, [wanted, get])
  if (Code) return <Code {...props} />
  if (!wanted) return null
  if (!failed) return waiting
  return frame(
    <Empty title="This part of the console could not be loaded" action={<Button variant="outline" onClick={() => get(true)}>Try again</Button>}>
      The server did not send it.
    </Empty>,
  )
}
