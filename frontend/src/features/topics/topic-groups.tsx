import { useQuery } from '@tanstack/react-query'
import { Link } from 'react-router'
import { LinkRow } from '@/components/list'
import { QueryError } from '@/components/query-error'
import { Table } from '@/components/ui/table'
import type { Cluster } from '@/features/clusters/api'
import { clusterPath } from '@/features/clusters/current-cluster'
import { groupsQuery, isShare } from '@/features/consumers/api'
import { GroupState } from '@/features/consumers/group-state'
import { Lag } from '@/features/consumers/lag'
import { formatNumber } from '@/lib/format'

/** The consumer groups that read a topic, with their lag on this topic only. */
export function TopicGroups({ cluster, topic }: { cluster: Cluster; topic: string }) {
  const groups = useQuery(groupsQuery(cluster.id, { topic, sort: '-lag', pageSize: 200 }))
  if (groups.isError) return <QueryError title="Can't read the consumer groups" query={groups} />
  if (!groups.data) {
    return (
      <p role="status" className="text-muted-foreground">
        Reading consumer groups
      </p>
    )
  }
  if (groups.data.total === 0) {
    return <p className="text-muted-foreground">No consumer group reads this topic.</p>
  }
  return (
    <>
      <Table className="min-w-xl">
        <thead>
          <tr>
            <th scope="col">Group</th>
            <th scope="col">State</th>
            <th scope="col" className="text-right">
              Members
            </th>
            <th scope="col" className="text-right">
              Lag on this topic
            </th>
          </tr>
        </thead>
        <tbody>
          {groups.data.groups.map((g) => (
            <LinkRow key={g.name} to={clusterPath(cluster.id, `consumers/${encodeURIComponent(g.name)}`)}>
              <td>
                <Link
                  to={clusterPath(cluster.id, `consumers/${encodeURIComponent(g.name)}`)}
                  className="font-mono text-[13px] font-medium break-all underline-offset-4 hover:underline"
                >
                  {g.name}
                </Link>
                {isShare(g) && <span className="ml-2 text-xs whitespace-nowrap text-muted-foreground">Share group</span>}
              </td>
              <td>
                <GroupState group={g} />
              </td>
              <td className="text-right tabular-nums">{formatNumber(g.members)}</td>
              <td className="text-right">
                {/* A group with members but no commits yet has no entry for the topic. */}
                <Lag value={g.topics.find((t) => t.name === topic)?.lag ?? null} />
              </td>
            </LinkRow>
          ))}
        </tbody>
      </Table>
      {groups.data.total > groups.data.groups.length && (
        <p className="mt-3 text-xs text-muted-foreground">
          Shows the {formatNumber(groups.data.groups.length)} groups that are furthest behind.
        </p>
      )}
    </>
  )
}
