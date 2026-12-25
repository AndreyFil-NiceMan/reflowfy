import type { ComponentProps } from 'react'
import { Link, useLocation } from 'react-router-dom'
import { runAddress, type RunSpot } from '../lib/runAddress'

/** Opens a run's panel over the page the link is on. */
export function RunLink({ id, spot, ...props }: { id: string; spot?: RunSpot } & Omit<ComponentProps<typeof Link>, 'to' | 'id'>) {
  return <Link to={runAddress(useLocation(), id, spot)} {...props} />
}
