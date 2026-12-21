import { useQuery } from '@tanstack/react-query'
import { useEffect, type ReactNode } from 'react'
import { Link, useParams } from 'react-router'
import { EmptyState, Page } from '@/components/page'
import { Button } from '@/components/ui/button'
import { clustersQuery, statusQuery, type Cluster, type ClusterStatus } from './api'
import { rememberCluster } from './current-cluster'

interface Props {
  title: string
  children: (cluster: Cluster, status: ClusterStatus) => ReactNode
}

/** A page about the cluster in the address. Shows its content once that cluster answers. */
export function ClusterPage({ title, children }: Props) {
  const { clusterId = '' } = useParams()
  const clusters = useQuery(clustersQuery)
  const cluster = clusters.data?.find((c) => c.id === clusterId)
  const status = useQuery({ ...statusQuery(clusterId), enabled: !!cluster })
  const known = !!cluster

  useEffect(() => {
    if (known) rememberCluster(clusterId)
  }, [known, clusterId])

  return (
    <Page title={title}>
      {clusters.isError ? (
        <EmptyState title="Can't load clusters" action={<Retry query={clusters} />}>
          {clusters.error.message}
        </EmptyState>
      ) : clusters.isPending ? null : !cluster ? (
        <EmptyState
          title="This cluster does not exist"
          action={
            <Button asChild>
              <Link to="/clusters">Manage clusters</Link>
            </Button>
          }
        >
          It may have been removed.
        </EmptyState>
      ) : status.data ? (
        <>
          {status.data.warnings.map((w) => (
            <p key={w} className="mb-4 max-w-[80ch] border-l-2 border-ring pl-3 leading-relaxed">
              {w}
            </p>
          ))}
          {children(cluster, status.data)}
        </>
      ) : status.isError ? (
        <EmptyState
          title={`Can't connect to ${cluster.name}`}
          action={
            <>
              <Retry query={status} />
              {!cluster.managed && (
                <Button asChild variant="outline">
                  <Link to={`/clusters/${encodeURIComponent(cluster.id)}/edit`}>Edit connection</Link>
                </Button>
              )}
            </>
          }
        >
          {status.error.message}
        </EmptyState>
      ) : (
        <p role="status" className="py-2 text-muted-foreground">
          Connecting to {cluster.name}
        </p>
      )}
    </Page>
  )
}

function Retry({ query }: { query: { refetch: () => unknown; isFetching: boolean } }) {
  return (
    <Button disabled={query.isFetching} onClick={() => void query.refetch()}>
      {query.isFetching ? 'Trying again' : 'Try again'}
    </Button>
  )
}
