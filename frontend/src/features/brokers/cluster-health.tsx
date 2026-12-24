import { Link, useParams } from 'react-router'
import { Fact, Facts } from '@/components/facts'
import { clusterPath } from '@/features/clusters/current-cluster'
import { StatusDot, type Tone } from '@/components/ui/status-dot'
import { Table } from '@/components/ui/table'
import { formatNumber, plural } from '@/lib/format'
import type { Overview } from './api'

const tones: Record<Overview['health'], Tone> = { healthy: 'good', degraded: 'warning', critical: 'bad' }

/** A new cluster has nothing that could be in sync. */
const isEmpty = (o: Overview) => o.health === 'healthy' && o.partitions === 0

function headline(o: Overview) {
  if (isEmpty(o)) return ['No partitions yet', 'Their health shows up here once this cluster has a topic.']
  switch (o.health) {
    case 'healthy':
      return ['All partitions are in sync', 'Every partition has a leader and all of its copies.']
    case 'degraded':
      return [
        `${plural(o.underReplicated, 'partition')} ${o.underReplicated === 1 ? 'is' : 'are'} missing copies`,
        'All data is available, but losing another broker could make some of it unavailable.',
      ]
    case 'critical':
      return [
        `${plural(o.offlinePartitions, 'partition')} ${o.offlinePartitions === 1 ? 'is' : 'are'} offline`,
        'Offline partitions have no leader, so nobody can read or write them until a broker with a copy returns.',
      ]
  }
}

export function ClusterHealth({ overview: o }: { overview: Overview }) {
  const [title, text] = headline(o)
  return (
    <section aria-label="Cluster health">
      <h2 className="flex items-center gap-2.5 text-lg font-semibold tracking-tight">
        <StatusDot tone={isEmpty(o) ? 'unknown' : tones[o.health]} className="size-2.5" />
        {title}
      </h2>
      <p className="mt-1 max-w-[70ch] text-muted-foreground">{text}</p>
      <div className="mt-4">
      <Facts>
        <Fact label="Controller">{o.controller === null ? 'Unknown' : `Node ${o.controller}`}</Fact>
        <Fact label="Topics">
          {formatNumber(o.topics)}
          {o.internalTopics > 0 && <span className="text-muted-foreground"> and {o.internalTopics} internal</span>}
        </Fact>
        <Fact label="Partitions">{formatNumber(o.partitions)}</Fact>
        <Fact label="Cluster ID">
          <span className="font-mono text-[13px] break-all">{o.clusterId}</span>
        </Fact>
      </Facts>
      </div>
    </section>
  )
}

export function Problems({ overview: o }: { overview: Overview }) {
  const { clusterId = '' } = useParams()
  const total = o.offlinePartitions + o.underReplicated
  if (total === 0) return null
  return (
    <section className="mt-8">
      <h2 className="mb-2 font-semibold">Affected partitions</h2>
      <Table className="min-w-xl">
        <thead>
          <tr>
            <th scope="col">Topic</th>
            <th scope="col" className="text-right">
              Partition
            </th>
            <th scope="col">State</th>
            <th scope="col">Copies in sync</th>
            <th scope="col">Missing on</th>
          </tr>
        </thead>
        <tbody>
          {o.problems.map((p) => (
            <tr key={`${p.topic}-${p.partition}`}>
              <td className="font-mono text-[13px] break-all">
                <Link
                  to={clusterPath(clusterId, `topics/${encodeURIComponent(p.topic)}`)}
                  className="underline-offset-4 hover:underline"
                >
                  {p.topic}
                </Link>
              </td>
              <td className="text-right tabular-nums">{p.partition}</td>
              <td>
                <span className="flex items-center gap-2 whitespace-nowrap">
                  <StatusDot tone={p.leader === null ? 'bad' : 'warning'} />
                  {p.leader === null ? 'Offline' : 'Missing copies'}
                </span>
              </td>
              <td className="tabular-nums">
                {p.inSync.length} of {p.replicas.length}
              </td>
              <td>
                {p.replicas
                  .filter((id) => !p.inSync.includes(id))
                  .map((id) => `Broker ${id}`)
                  .join(', ')}
              </td>
            </tr>
          ))}
        </tbody>
      </Table>
      {total > o.problems.length && (
        <p className="mt-3 text-muted-foreground">
          Showing the first {o.problems.length} of {formatNumber(total)}.
        </p>
      )}
    </section>
  )
}
