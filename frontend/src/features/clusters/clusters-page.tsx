import { useQuery } from '@tanstack/react-query'
import { Pencil, Plus, Trash2 } from 'lucide-react'
import { useState } from 'react'
import { Link, Outlet } from 'react-router'
import { LinkRow } from '@/components/list'
import { EmptyState, Page } from '@/components/page'
import { QueryError } from '@/components/query-error'
import { Button } from '@/components/ui/button'
import { ConfirmDialog } from '@/components/ui/dialog'
import { Input } from '@/components/ui/field'
import { StatusDot } from '@/components/ui/status-dot'
import { Table } from '@/components/ui/table'
import { plural } from '@/lib/format'
import { useCan } from '@/features/auth/api'
import { clustersQuery, statusQuery, useRemoveCluster, type Cluster } from './api'
import { ClusterMark, ReadOnlyBadge } from './cluster-label'
import { clusterPath } from './current-cluster'

export function ClustersPage() {
  const query = useQuery(clustersQuery)
  const clusters = query.data
  const [search, setSearch] = useState('')
  const [removing, setRemoving] = useState<Cluster>()
  const admin = useCan('admin')

  const text = search.trim().toLowerCase()
  const shown = clusters?.filter((c) =>
    [c.name, ...c.bootstrapServers].some((value) => value.toLowerCase().includes(text)),
  )
  const addButton = admin && (
    <Button asChild>
      <Link to="/clusters/new">
        <Plus />
        Add cluster
      </Link>
    </Button>
  )

  return (
    <Page title="Clusters" actions={clusters?.length ? addButton : undefined}>
      {!clusters && query.isError ? (
        <QueryError title="Can't load clusters" query={query} />
      ) : clusters?.length === 0 ? (
        <EmptyState title={admin ? 'Connect your first cluster' : 'There are no clusters for you yet'} action={addButton}>
          {admin
            ? 'Add the address of a Kafka cluster to browse its topics, messages and consumer groups.'
            : 'Ask an admin to give you access to one, or to add it.'}
        </EmptyState>
      ) : shown ? (
        <>
          <Input
            data-page-search
            type="search"
            aria-label="Search clusters"
            placeholder="Search by name or server"
            className="mb-4 max-w-xs"
            value={search}
            onChange={(e) => setSearch(e.target.value)}
          />
          {shown.length === 0 ? (
            <p className="text-muted-foreground">No cluster matches that search.</p>
          ) : (
            <Table className="min-w-2xl">
              <thead>
                <tr>
                  <th scope="col">Name</th>
                  <th scope="col">Status</th>
                  <th scope="col">Bootstrap servers</th>
                  <th scope="col">Security</th>
                  <th scope="col">
                    <span className="sr-only">Actions</span>
                  </th>
                </tr>
              </thead>
              <tbody>
                {shown.map((c) => (
                  <ClusterRow key={c.id} cluster={c} onRemove={() => setRemoving(c)} />
                ))}
              </tbody>
            </Table>
          )}
        </>
      ) : null}

      {removing && <RemoveDialog cluster={removing} onClose={() => setRemoving(undefined)} />}
      <Outlet />
    </Page>
  )
}

function security({ tls, sasl }: Cluster) {
  const parts = [tls.enabled && (tls.skipVerify ? 'TLS, not verified' : 'TLS'), sasl.mechanism].filter(Boolean)
  return parts.join(', ') || 'None'
}

function ClusterRow({ cluster: c, onRemove }: { cluster: Cluster; onRemove: () => void }) {
  const admin = useCan('admin')
  return (
    <LinkRow to={clusterPath(c.id, 'brokers')}>
      <td>
        <Link to={clusterPath(c.id, 'brokers')} className="font-medium underline-offset-4 hover:underline">
          <ClusterMark color={c.color} className="mr-2" />
          {c.name}
        </Link>
        <ReadOnlyBadge cluster={c} className="ml-2" />
      </td>
      <td className="max-w-80">
        <StatusCell id={c.id} />
      </td>
      <td className="font-mono text-[13px]">
        {c.bootstrapServers.map((s) => (
          <div key={s}>{s}</div>
        ))}
      </td>
      <td>{security(c)}</td>
      <td className="w-0 whitespace-nowrap">
        {c.managed ? (
          <span className="text-xs text-muted-foreground">Set by environment</span>
        ) : !admin ? null : (
          <div className="-my-1.5 flex justify-end">
            <Button asChild variant="ghost" size="icon">
              <Link to={`/clusters/${encodeURIComponent(c.id)}/edit`} aria-label={`Edit ${c.name}`}>
                <Pencil />
              </Link>
            </Button>
            <Button variant="ghost" size="icon" aria-label={`Remove ${c.name}`} onClick={onRemove}>
              <Trash2 />
            </Button>
          </div>
        )}
      </td>
    </LinkRow>
  )
}

function StatusCell({ id }: { id: string }) {
  const { data, error } = useQuery({ ...statusQuery(id), refetchInterval: 30_000 })
  // An error after a success means the cluster went away.
  const tone = error ? 'bad' : !data ? 'unknown' : data.warnings.length ? 'warning' : 'good'
  return (
    <div className="flex items-start gap-2">
      <StatusDot tone={tone} className="mt-1.5" />
      <div>
        {error ? 'Not connected' : data ? `Connected, ${plural(data.brokers, 'broker')}` : 'Connecting'}
        {(error ? [error.message] : (data?.warnings ?? [])).map((text) => (
          <p key={text} title={text} className="mt-0.5 line-clamp-2 text-xs leading-relaxed text-muted-foreground">
            {text}
          </p>
        ))}
      </div>
    </div>
  )
}

function RemoveDialog({ cluster, onClose }: { cluster: Cluster; onClose: () => void }) {
  const remove = useRemoveCluster()
  return (
    <ConfirmDialog
      title={`Remove ${cluster.name}?`}
      description="Kafscope forgets this connection and its saved password. Nothing in the Kafka cluster changes."
      action="Remove"
      pending={remove.isPending}
      error={remove.error?.message}
      onConfirm={() => remove.mutate(cluster.id, { onSuccess: onClose })}
      onClose={onClose}
    />
  )
}
