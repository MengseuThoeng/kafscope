import { useQuery } from '@tanstack/react-query'
import { Link } from 'react-router'
import { Pages, SortHeader, useListParams } from '@/components/list'
import { EmptyState } from '@/components/page'
import { QueryError } from '@/components/query-error'
import { Input } from '@/components/ui/field'
import { Table } from '@/components/ui/table'
import type { Cluster } from '@/features/clusters/api'
import { ClusterPage } from '@/features/clusters/cluster-page'
import { clusterPath } from '@/features/clusters/current-cluster'
import { formatNumber, plural } from '@/lib/format'
import { groupsQuery } from './api'
import { GroupState } from './group-state'
import { Lag } from './lag'

export function ConsumersPage() {
  return <ClusterPage title="Consumers">{(cluster) => <GroupList key={cluster.id} cluster={cluster} />}</ClusterPage>
}

function GroupList({ cluster }: { cluster: Cluster }) {
  const [params, change] = useListParams()
  const search = params.get('search') ?? ''
  const sort = params.get('sort') ?? 'name'
  const groups = useQuery(groupsQuery(cluster.id, { search: search.trim(), sort, page: Number(params.get('page')) || 1 }))

  if (groups.isError) return <QueryError title="Can't read the consumer groups" query={groups} />
  const header = { sort, onSort: (s: string) => change('sort', s === 'name' ? '' : s) }
  return (
    <>
      <div className="mb-3 flex flex-wrap items-center gap-x-6 gap-y-3">
        <Input
          data-page-search
          type="search"
          aria-label="Search consumer groups"
          placeholder="Search by name"
          className="max-w-xs"
          value={search}
          onChange={(e) => change('search', e.target.value)}
        />
        <p role="status" className="ml-auto text-xs text-muted-foreground tabular-nums">
          {groups.data ? plural(groups.data.total, 'group') : 'Reading consumer groups'}
        </p>
      </div>
      {!groups.data ? null : groups.data.total > 0 ? (
        <>
          <Table className="min-w-2xl">
            <thead>
              <tr>
                <SortHeader {...header} by="name" label="Group" />
                <th scope="col">State</th>
                <SortHeader {...header} by="members" label="Members" numeric />
                <th scope="col">Topics</th>
                <SortHeader {...header} by="lag" label="Lag" numeric />
              </tr>
            </thead>
            <tbody>
              {groups.data.groups.map((g) => (
                <tr key={g.name}>
                  <td>
                    <Link
                      to={clusterPath(cluster.id, `consumers/${encodeURIComponent(g.name)}`)}
                      className="font-mono text-[13px] font-medium break-all underline-offset-4 hover:underline"
                    >
                      {g.name}
                    </Link>
                    {g.protocolType === 'connect' && <span className="ml-2 text-xs text-muted-foreground">Connect</span>}
                  </td>
                  <td>
                    <GroupState group={g} />
                  </td>
                  <td className="text-right tabular-nums">{formatNumber(g.members)}</td>
                  <td className="max-w-80 truncate font-mono text-[13px]" title={g.topics.map((t) => t.name).join(', ')}>
                    {g.topics.length === 0 ? (
                      <span className="font-sans text-muted-foreground">None yet</span>
                    ) : (
                      g.topics.map((t) => t.name).join(', ')
                    )}
                  </td>
                  <td className="text-right">
                    <Lag value={g.lag} />
                  </td>
                </tr>
              ))}
            </tbody>
          </Table>
          <Pages page={groups.data} onPage={(n) => change('page', n > 1 ? `${n}` : '')} />
        </>
      ) : search.trim() ? (
        <p className="text-muted-foreground">No consumer group matches that search.</p>
      ) : (
        <EmptyState title="This cluster has no consumer groups yet">
          A group shows up here once a consumer that uses a group ID connects to {cluster.name}.
        </EmptyState>
      )}
    </>
  )
}
