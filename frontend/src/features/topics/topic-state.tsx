import { StatusDot } from '@/components/ui/status-dot'
import { formatNumber } from '@/lib/format'
import type { Topic } from './api'

export function TopicState({ topic: t }: { topic: Topic }) {
  const parts = [
    t.offline > 0 && `${formatNumber(t.offline)} offline`,
    t.underReplicated > 0 && `${formatNumber(t.underReplicated)} missing copies`,
  ].filter(Boolean)
  return (
    <span className="flex items-center gap-2 whitespace-nowrap">
      <StatusDot tone={t.offline ? 'bad' : t.underReplicated ? 'warning' : 'good'} />
      {parts.join(', ') || 'In sync'}
    </span>
  )
}
