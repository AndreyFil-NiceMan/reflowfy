// Apart from controls.tsx: the Overview has no list, menu or search, and does not fetch their code.
import type { ReactElement, ReactNode } from 'react'
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip'

export function Tip({ text, children }: { text: ReactNode; children: ReactElement }) {
  return (
    <Tooltip>
      <TooltipTrigger render={children} delay={300} />
      <TooltipContent>{text}</TooltipContent>
    </Tooltip>
  )
}
