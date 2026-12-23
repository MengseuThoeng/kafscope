import { StatusDot, type Tone } from '@/components/ui/status-dot'
import type { Group } from './api'

const states: Record<string, [Tone, string]> = {
  Stable: ['good', 'Active'],
  Empty: ['unknown', 'No members'],
  PreparingRebalance: ['warning', 'Rebalancing'],
  CompletingRebalance: ['warning', 'Rebalancing'],
  Assigning: ['warning', 'Rebalancing'],
  Reconciling: ['warning', 'Rebalancing'],
  Dead: ['bad', 'Gone'],
}

/** The state in words. Kafka's own name is in the tooltip. */
export function GroupState({ group }: { group: Pick<Group, 'state' | 'error'> }) {
  const [tone, label] = group.error ? (['bad', "Can't read"] as const) : (states[group.state] ?? ['unknown', group.state || 'Unknown'])
  return (
    <span className="flex items-center gap-2 whitespace-nowrap" title={group.error ?? group.state}>
      <StatusDot tone={tone} />
      {label}
    </span>
  )
}

/** Kafka only changes the offsets of a group without members. */
export const canChange = (group: Pick<Group, 'state'>) => group.state === 'Empty'
