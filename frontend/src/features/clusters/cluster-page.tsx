import { useQuery } from '@tanstack/react-query'
import { useEffect, type ReactNode } from 'react'
import { Link, useParams } from 'react-router'
import { EmptyState, Page } from '@/components/page'
import { QueryError } from '@/components/query-error'
import { Button } from '@/components/ui/button'
import { useCan } from '@/features/auth/api'
import { clustersQuery, statusQuery, type Cluster, type ClusterStatus } from './api'
import { ReadOnlyBadge } from './cluster-label'
import { clusterPath, rememberCluster } from './current-cluster'

interface Props {
  title: string
  /** The list this page belongs to, linked before the title. */
  parent?: { label: string; page: string }
  /** Shown next to the title once the cluster answers. */
  actions?: (cluster: Cluster) => ReactNode
  children: (cluster: Cluster, status: ClusterStatus) => ReactNode
}

/** A page about the cluster in the address. Shows its content once that cluster answers. */
export function ClusterPage({ title, parent, actions, children }: Props) {
  const { clusterId = '' } = useParams()
  const clusters = useQuery(clustersQuery)
  const cluster = clusters.data?.find((c) => c.id === clusterId)
  const status = useQuery({ ...statusQuery(clusterId), enabled: !!cluster })
  const known = !!cluster
  const admin = useCan('admin')

  useEffect(() => {
    if (known) rememberCluster(clusterId)
  }, [known, clusterId])

  return (
    <Page
      title={title}
      parent={parent && { label: parent.label, to: clusterPath(clusterId, parent.page) }}
      badge={cluster && <ReadOnlyBadge cluster={cluster} />}
      actions={cluster && status.data && actions?.(cluster)}
    >
      {clusters.isError ? (
        <QueryError title="Can't load clusters" query={clusters} />
      ) : clusters.isPending ? null : !cluster ? (
        <EmptyState
          title="This cluster does not exist"
          action={
            <Button asChild>
              <Link to="/clusters">All clusters</Link>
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
        <QueryError
          title={`Can't connect to ${cluster.name}`}
          query={status}
          actions={
            admin &&
            !cluster.managed && (
              <Button asChild variant="outline">
                <Link to={`/clusters/${encodeURIComponent(cluster.id)}/edit`}>Edit connection</Link>
              </Button>
            )
          }
        />
      ) : (
        <p role="status" className="py-2 text-muted-foreground">
          Connecting to {cluster.name}
        </p>
      )}
    </Page>
  )
}
