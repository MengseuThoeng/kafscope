import { keepPreviousData, queryOptions, useQuery } from '@tanstack/react-query'
import { Bell } from 'lucide-react'
import { useState } from 'react'
import { Button } from '@/components/ui/button'
import { Select } from '@/components/ui/field'
import { StatusDot } from '@/components/ui/status-dot'
import { Table } from '@/components/ui/table'
import { alertsQuery, covers } from '@/features/alerts/api'
import { RuleDialog } from '@/features/alerts/rule-dialog'
import { useCan } from '@/features/auth/api'
import { api } from '@/lib/api'
import { formatNumber, formatTime } from '@/lib/format'
import { cn } from '@/lib/utils'
import { LagChart, type Point } from './lag-chart'

export interface History {
  /** How far it can go back. Zero means that nothing is recorded. */
  days: number
  from: number
  to: number
  step: number
  points: Point[]
  /** Those with a history of their own. Empty if there is only one. */
  topics: string[]
}

const historyQuery = (cluster: string, group: string, topic: string, hours: number) => {
  const params = new URLSearchParams({ hours: `${hours}` })
  if (topic) params.set('topic', topic)
  return queryOptions({
    queryKey: ['cluster', cluster, 'group', group, 'lag', topic, hours],
    queryFn: ({ signal }) =>
      api<History>(`/clusters/${encodeURIComponent(cluster)}/groups/${encodeURIComponent(group)}/lag?${params}`, { signal }),
    placeholderData: keepPreviousData,
    refetchInterval: 60_000,
    retry: false,
  })
}

const ranges = [
  { hours: 1, label: 'Last hour' },
  { hours: 6, label: 'Last 6 hours' },
  { hours: 24, label: 'Last 24 hours' },
  { hours: 24 * 7, label: 'Last 7 days' },
  { hours: 24 * 30, label: 'Last 30 days' },
  { hours: 24 * 90, label: 'Last 90 days' },
]

export function LagHistory({ clusterId, group }: { clusterId: string; group: string }) {
  const [hours, setHours] = useState(6)
  const [topic, setTopic] = useState('')
  const [table, setTable] = useState(false)
  const [adding, setAdding] = useState(false)
  const [added, setAdded] = useState(false)
  const editor = useCan('editor', clusterId)
  const history = useQuery(historyQuery(clusterId, group, topic, hours))
  const alerts = useQuery(alertsQuery(clusterId))

  const h = history.data
  if (h?.days === 0) return null
  const firing = alerts.data?.firing.find((a) => a.group === group)
  // The limits are about the whole group, not one topic.
  const limits = topic ? [] : (alerts.data?.rules ?? []).filter((r) => covers(r, group)).map((r) => r.lag)

  return (
    <section aria-label="Lag over time" className="mb-8">
      <div className="mb-3 flex flex-wrap items-center gap-2">
        <Select aria-label="Time range" className="w-auto" value={hours} onChange={(e) => setHours(Number(e.target.value))}>
          {ranges
            .filter((r) => r.hours <= Math.max(h?.days ?? 1, 1) * 24)
            .map((r) => (
              <option key={r.hours} value={r.hours}>
                {r.label}
              </option>
            ))}
        </Select>
        {!!h?.topics.length && (
          <Select aria-label="Topic" className="w-auto max-w-60" value={topic} onChange={(e) => setTopic(e.target.value)}>
            <option value="">All topics</option>
            {h.topics.map((t) => (
              <option key={t}>{t}</option>
            ))}
          </Select>
        )}
        {firing && (
          <p className="flex items-center gap-2 px-1">
            <StatusDot tone="bad" />
            Over the limit since {formatTime(Date.parse(firing.started)).slice(0, 16)}
          </p>
        )}
        <p role="status" className="px-1 empty:hidden">
          {added && !firing && 'Alert added.'}
        </p>
        <div className="ml-auto flex gap-2">
          {!!h?.points.length && (
            <Button variant="ghost" aria-pressed={table} onClick={() => setTable(!table)}>
              {table ? 'Show chart' : 'Show table'}
            </Button>
          )}
          {editor && (
            <Button variant="outline" onClick={() => setAdding(true)}>
              <Bell />
              Add alert
            </Button>
          )}
        </div>
      </div>
      {history.isError ? (
        <p role="alert" className="text-destructive">
          {history.error.message}
        </p>
      ) : !h ? (
        <div className="h-50" />
      ) : h.points.length === 0 ? (
        <p className="max-w-[60ch] leading-relaxed text-muted-foreground">
          There is no lag recorded for this time. Kafscope reads it every minute while it runs, so the chart fills up from
          now on.
        </p>
      ) : table ? (
        <HistoryTable points={h.points} />
      ) : (
        <div className={cn('transition-opacity', history.isPlaceholderData && 'opacity-50')}>
          <LagChart points={h.points} from={h.from} to={h.to} step={h.step} limits={limits} />
        </div>
      )}
      {adding && (
        <RuleDialog clusterId={clusterId} group={group} onClose={() => setAdding(false)} onSaved={() => setAdded(true)} />
      )}
    </section>
  )
}

function HistoryTable({ points }: { points: Point[] }) {
  return (
    <div className="max-h-80 overflow-y-auto">
      <Table className="max-w-md">
        <thead>
          <tr>
            <th scope="col">Time</th>
            <th scope="col" className="text-right">
              Highest lag
            </th>
          </tr>
        </thead>
        <tbody>
          {points.toReversed().map(([time, lag]) => (
            <tr key={time}>
              <td className="tabular-nums">{formatTime(time).slice(0, 16)}</td>
              <td className="text-right font-mono text-[13px]">{formatNumber(lag)}</td>
            </tr>
          ))}
        </tbody>
      </Table>
    </div>
  )
}
