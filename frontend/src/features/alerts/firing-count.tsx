import { useQuery } from '@tanstack/react-query'
import { alertsQuery } from './api'

/** How many alerts are firing, for the navigation. */
export function FiringCount({ clusterId }: { clusterId: string }) {
  const { data } = useQuery(alertsQuery(clusterId))
  const n = data?.firing.length
  if (!n) return null
  return (
    <span className="flex items-center gap-1.5 text-xs text-foreground tabular-nums md:ml-auto">
      <span aria-hidden="true" className="size-2 rounded-full bg-destructive" />
      <span aria-hidden="true">{n}</span>
      <span className="sr-only">{`, ${n} firing`}</span>
    </span>
  )
}
