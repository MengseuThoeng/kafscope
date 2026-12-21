import { cn } from '@/lib/utils'

const colors = { good: 'bg-success', warning: 'bg-ring', bad: 'bg-destructive', unknown: 'bg-muted-foreground' }

export type Tone = keyof typeof colors

/** Only decoration: always put the state in words next to it. */
export function StatusDot({ tone, className }: { tone: Tone; className?: string }) {
  return <span aria-hidden="true" className={cn('size-2 shrink-0 rounded-full', colors[tone], className)} />
}
