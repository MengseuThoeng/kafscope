import { formatNumber } from '@/lib/format'
import { cn } from '@/lib/utils'

/** Messages a group has yet to read. Zero is quiet, so the ones behind stand out. */
export function Lag({ value }: { value: number | null }) {
  if (value === null) return <span className="text-muted-foreground">Unknown</span>
  return (
    <span className={cn('font-mono text-[13px] tabular-nums', value === 0 && 'text-muted-foreground')}>
      {formatNumber(value)}
    </span>
  )
}
