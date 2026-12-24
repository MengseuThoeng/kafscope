import { Lock } from 'lucide-react'
import { cn } from '@/lib/utils'
import type { Cluster, ClusterColor } from './api'
import { useCurrentCluster } from './current-cluster'

export const clusterColors: Record<ClusterColor, { label: string; className: string }> = {
  red: { label: 'Red', className: 'bg-label-red' },
  orange: { label: 'Orange', className: 'bg-label-orange' },
  green: { label: 'Green', className: 'bg-label-green' },
  blue: { label: 'Blue', className: 'bg-label-blue' },
  purple: { label: 'Purple', className: 'bg-label-purple' },
}

/** The color of a cluster. Only decoration: always put its name next to it. */
export function ClusterMark({ color, className }: { color: ClusterColor | ''; className?: string }) {
  if (!color) return null
  return (
    <span
      aria-hidden="true"
      data-color={color}
      className={cn('inline-block size-2.5 shrink-0 rounded-[3px]', clusterColors[color].className, className)}
    />
  )
}

/** Runs across the top of the app, so that every page shows which cluster it is about. */
export function ClusterStrip() {
  const color = useCurrentCluster()?.color
  if (!color) return null
  return (
    <div
      aria-hidden="true"
      className={cn('pointer-events-none fixed inset-x-0 top-0 z-35 h-1', clusterColors[color].className)}
    />
  )
}

/** Names the cluster in a sentence, for dialogs that change something. */
export function CurrentCluster() {
  const cluster = useCurrentCluster()
  if (!cluster) return null
  return (
    <span className="font-medium text-foreground">
      <ClusterMark color={cluster.color} className="mr-1.5 ml-0.5" />
      {cluster.name}
    </span>
  )
}

export function ReadOnlyBadge({ cluster, className }: { cluster: Cluster; className?: string }) {
  if (!cluster.readOnly) return null
  return (
    <span
      title="Kafscope refuses every change to this cluster."
      className={cn(
        'inline-flex h-5.5 shrink-0 items-center gap-1 rounded-md border border-ring px-1.5 text-xs font-medium whitespace-nowrap text-ring',
        className,
      )}
    >
      <Lock aria-hidden="true" className="size-3" />
      {/* Only the lock on phones, so that the name next to it keeps its room. */}
      <span className="max-sm:sr-only">Read-only</span>
    </span>
  )
}
