import { useQuery } from '@tanstack/react-query'
import { useState } from 'react'
import { Link, useNavigate } from 'react-router'
import { QueryError } from '@/components/query-error'
import { Input } from '@/components/ui/field'
import { StatusDot } from '@/components/ui/status-dot'
import { Table } from '@/components/ui/table'
import { ClusterPage } from '@/features/clusters/cluster-page'
import { clusterPath } from '@/features/clusters/current-cluster'
import { formatBytes, formatNumber } from '@/lib/format'
import { brokersQuery, overviewQuery, type Broker } from './api'
import { ClusterHealth, Problems } from './cluster-health'

export function BrokersPage() {
  return <ClusterPage title="Brokers">{(cluster) => <Brokers key={cluster.id} clusterId={cluster.id} />}</ClusterPage>
}

function Brokers({ clusterId }: { clusterId: string }) {
  const overview = useQuery(overviewQuery(clusterId))
  const brokers = useQuery(brokersQuery(clusterId))
  const failed = [overview, brokers].find((q) => q.isError)

  // After a failed refresh, old numbers would look like the current state.
  if (failed) return <QueryError title="Can't read the cluster state" query={failed} />
  if (!overview.data || !brokers.data) {
    return (
      <p role="status" className="py-2 text-muted-foreground">
        Reading the cluster state
      </p>
    )
  }
  return (
    <>
      <ClusterHealth overview={overview.data} />
      <BrokerTable clusterId={clusterId} brokers={brokers.data} />
      <Problems overview={overview.data} />
    </>
  )
}

function BrokerTable({ clusterId, brokers }: { clusterId: string; brokers: Broker[] }) {
  const navigate = useNavigate()
  const [search, setSearch] = useState('')
  const text = search.trim().toLowerCase()
  const shown = brokers.filter((b) => [`${b.id}`, b.address, b.rack].some((v) => v.toLowerCase().includes(text)))
  const hasRacks = brokers.some((b) => b.rack)

  return (
    <section className="mt-8">
      <div className="mb-3 flex flex-wrap items-center gap-3">
        <h2 className="font-semibold">Brokers</h2>
        <Input
          data-page-search
          type="search"
          aria-label="Search brokers"
          placeholder={hasRacks ? 'Search by ID, address or rack' : 'Search by ID or address'}
          className="ml-auto max-w-xs"
          value={search}
          onChange={(e) => setSearch(e.target.value)}
        />
      </div>
      {shown.length === 0 ? (
        <p className="text-muted-foreground">No broker matches that search.</p>
      ) : (
        <Table className="min-w-2xl">
          <thead>
            <tr>
              <th scope="col">Broker</th>
              <th scope="col">State</th>
              <th scope="col">Address</th>
              {hasRacks && <th scope="col">Rack</th>}
              <th scope="col">Kafka version</th>
              <th scope="col" className="text-right">
                Leads
              </th>
              <th scope="col" className="text-right">
                Copies
              </th>
              <th scope="col" className="text-right">
                Disk used
              </th>
            </tr>
          </thead>
          <tbody>
            {shown.map((b) => (
              <tr
                key={b.id}
                className={b.online ? 'cursor-pointer' : 'hover:bg-transparent!'}
                onClick={() => {
                  // Selecting text, such as the address, also ends in a click.
                  if (b.online && !getSelection()?.toString()) void navigate(clusterPath(clusterId, `brokers/${b.id}`))
                }}
              >
                <td className="whitespace-nowrap">
                  {b.online ? (
                    <Link
                      to={clusterPath(clusterId, `brokers/${b.id}`)}
                      className="font-medium underline-offset-4 hover:underline"
                      // The link works on its own, also with Ctrl+click.
                      onClick={(e) => e.stopPropagation()}
                    >
                      Broker {b.id}
                    </Link>
                  ) : (
                    <span className="font-medium">Broker {b.id}</span>
                  )}
                  {b.controller && <span className="ml-2 text-xs text-muted-foreground">Controller</span>}
                </td>
                <td className="whitespace-nowrap">
                  <span className="flex items-center gap-2">
                    <StatusDot tone={!b.online ? 'bad' : b.outOfSync > 0 ? 'warning' : 'good'} />
                    {!b.online ? 'Offline' : b.outOfSync > 0 ? `Online, ${formatNumber(b.outOfSync)} behind` : 'Online'}
                  </span>
                </td>
                <td className="font-mono text-[13px]">{b.address || <Unknown />}</td>
                {hasRacks && <td>{b.rack || <Unknown />}</td>}
                <td>{b.version || <Unknown />}</td>
                <td className="text-right tabular-nums">{formatNumber(b.leaders)}</td>
                <td className="text-right tabular-nums">{formatNumber(b.replicas)}</td>
                <td className="text-right whitespace-nowrap tabular-nums">
                  {b.sizeBytes === null ? <Unknown /> : formatBytes(b.sizeBytes)}
                </td>
              </tr>
            ))}
          </tbody>
        </Table>
      )}
      <p className="mt-3 max-w-[80ch] text-xs text-muted-foreground">
        Leads is the number of partitions a broker serves. Copies counts every partition it stores, including those.
      </p>
    </section>
  )
}

const Unknown = () => <span className="font-sans text-muted-foreground">Unknown</span>
