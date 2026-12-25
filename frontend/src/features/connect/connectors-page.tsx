import { useQuery } from '@tanstack/react-query'
import { Plus } from 'lucide-react'
import { Link } from 'react-router'
import { LinkRow, Pages, SearchField, SortHeader, useListParams } from '@/components/list'
import { EmptyState } from '@/components/page'
import { QueryError } from '@/components/query-error'
import { Button } from '@/components/ui/button'
import { Table } from '@/components/ui/table'
import { useCan, useCanChange } from '@/features/auth/api'
import type { Cluster } from '@/features/clusters/api'
import { ClusterPage } from '@/features/clusters/cluster-page'
import { clusterPath } from '@/features/clusters/current-cluster'
import { formatNumber, plural } from '@/lib/format'
import { connectorsQuery, type Connector } from './api'
import { ConnectorState, TaskSummary, shortClass } from './connector-state'

export function ConnectorsPage() {
  const admin = useCan('admin')
  return (
    <ClusterPage title="Connect" actions={(cluster) => cluster.connect.length > 0 && <NewConnector cluster={cluster} />}>
      {(cluster, status) =>
        cluster.connect.length > 0 ? (
          <ConnectorList key={cluster.id} cluster={cluster} shown={status.warnings} />
        ) : (
          <EmptyState
            title="This cluster has no Kafka Connect address"
            action={
              admin &&
              !cluster.managed && (
                <Button asChild>
                  <Link to={`/clusters/${encodeURIComponent(cluster.id)}/edit`}>Edit connection</Link>
                </Button>
              )
            }
          >
            {!admin ? (
              'An admin can add the address of a Kafka Connect worker to show its connectors here.'
            ) : cluster.managed ? (
              <>
                {cluster.name} is set by environment variables. Add{' '}
                <span className="font-mono text-[13px] break-all">KAFSCOPE_CLUSTERS_0_CONNECT_0_URL</span> with the number
                of this cluster, and restart Kafscope.
              </>
            ) : (
              'Add the address of a Kafka Connect worker to see its connectors here.'
            )}
          </EmptyState>
        )
      }
    </ClusterPage>
  )
}

function NewConnector({ cluster }: { cluster: Cluster }) {
  if (!useCanChange(cluster)) return null
  return (
    <Button asChild>
      <Link to={clusterPath(cluster.id, 'connect/new')}>
        <Plus />
        New connector
      </Link>
    </Button>
  )
}

const pathOf = (cluster: string, c: Connector) =>
  clusterPath(cluster, `connect/${encodeURIComponent(c.connect)}/${encodeURIComponent(c.name)}`)

/** `shown` are the problems that the page already shows above. */
function ConnectorList({ cluster, shown }: { cluster: Cluster; shown: string[] }) {
  const [params, change] = useListParams()
  const search = params.get('search') ?? ''
  const sort = params.get('sort') ?? 'state'
  const connectors = useQuery(
    connectorsQuery(cluster.id, { search: search.trim(), sort, page: Number(params.get('page')) || 1 }),
  )

  if (connectors.isError) return <QueryError title="Can't read the connectors" query={connectors} />
  const header = { sort, onSort: (s: string) => change('sort', s === 'state' ? '' : s) }
  const data = connectors.data
  const several = cluster.connect.length > 1
  return (
    <>
      {data?.problems
        .filter((p) => !shown.includes(p))
        .map((p) => (
          <p key={p} className="mb-4 max-w-[80ch] border-l-2 border-ring pl-3 leading-relaxed">
            {p}
          </p>
        ))}
      <div className="mb-3 flex flex-wrap items-center gap-x-6 gap-y-3">
        <SearchField label="Search connectors" value={search} onSearch={(s) => change('search', s)} />
        <p role="status" className="ml-auto text-xs text-muted-foreground tabular-nums">
          {!data ? (
            'Reading connectors'
          ) : (
            <>
              {plural(data.total, 'connector')}
              {data.failed > 0 && <span className="text-destructive">, {formatNumber(data.failed)} with a failure</span>}
            </>
          )}
        </p>
      </div>
      {!data ? null : data.total > 0 ? (
        <>
          <Table className="min-w-2xl">
            <thead>
              <tr>
                <SortHeader {...header} by="name" label="Connector" />
                <SortHeader {...header} by="state" label="State" />
                <th scope="col">Tasks</th>
                <th scope="col">Direction</th>
                <th scope="col">Class</th>
                {several && <th scope="col">Connect cluster</th>}
              </tr>
            </thead>
            <tbody>
              {data.connectors.map((c) => (
                <LinkRow key={`${c.connect}/${c.name}`} to={pathOf(cluster.id, c)}>
                  <td>
                    <Link
                      to={pathOf(cluster.id, c)}
                      className="font-mono text-[13px] font-medium break-all underline-offset-4 hover:underline"
                    >
                      {c.name}
                    </Link>
                  </td>
                  <td>
                    <ConnectorState state={c.state} failed={c.failed} />
                  </td>
                  <td>
                    <TaskSummary tasks={c.tasks} />
                  </td>
                  <td className="whitespace-nowrap">{direction[c.type]}</td>
                  <td className="max-w-44 truncate font-mono text-[13px]" title={c.class}>
                    {shortClass(c.class)}
                  </td>
                  {several && <td>{c.connect}</td>}
                </LinkRow>
              ))}
            </tbody>
          </Table>
          <Pages page={data} onPage={(n) => change('page', n > 1 ? `${n}` : '')} />
        </>
      ) : search.trim() ? (
        <p className="text-muted-foreground">No connector matches that search.</p>
      ) : data.problems.length === 0 ? (
        <EmptyState title="There are no connectors yet">
          A connector copies data between Kafka and another system, such as a database.
        </EmptyState>
      ) : null}
    </>
  )
}

export const direction: Record<Connector['type'], string> = {
  source: 'Into Kafka',
  sink: 'Out of Kafka',
  '': 'Unknown',
}
