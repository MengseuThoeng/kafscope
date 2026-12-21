import { useQuery } from '@tanstack/react-query'
import { Pencil, Plus, Trash2 } from 'lucide-react'
import { useState } from 'react'
import { Link, Outlet } from 'react-router'
import { EmptyState, Page } from '@/components/page'
import { Button } from '@/components/ui/button'
import { ConfirmDialog } from '@/components/ui/dialog'
import { Input } from '@/components/ui/field'
import { Table } from '@/components/ui/table'
import { cn } from '@/lib/utils'
import { brokerCount, clustersQuery, statusQuery, useRemoveCluster, type Cluster } from './api'
import { clusterPath } from './current-cluster'

export function ClustersPage() {
  const { data: clusters, error, isFetching, refetch } = useQuery(clustersQuery)
  const [search, setSearch] = useState('')
  const [removing, setRemoving] = useState<Cluster>()

  const text = search.trim().toLowerCase()
  const shown = clusters?.filter((c) =>
    [c.name, ...c.bootstrapServers].some((value) => value.toLowerCase().includes(text)),
  )
  const addButton = (
    <Button asChild>
      <Link to="/clusters/new">
        <Plus />
        Add cluster
      </Link>
    </Button>
  )

  return (
    <Page title="Clusters" actions={clusters?.length ? addButton : undefined}>
      {!clusters && error ? (
        <EmptyState
          title="Can't load clusters"
          action={
            <Button disabled={isFetching} onClick={() => void refetch()}>
              Try again
            </Button>
          }
        >
          {error.message}
        </EmptyState>
      ) : clusters?.length === 0 ? (
        <EmptyState title="Connect your first cluster" action={addButton}>
          Add the address of a Kafka cluster to browse its topics, messages and consumer groups.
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
              <thead className="border-b text-xs text-muted-foreground">
                <tr className="*:h-8 *:pr-6 *:font-medium">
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
  return (
    <tr className="border-b align-top *:py-2.5 *:pr-6 hover:bg-muted/50">
      <td>
        <Link to={clusterPath(c.id, 'brokers')} className="font-medium underline-offset-4 hover:underline">
          {c.name}
        </Link>
        {c.readOnly && <span className="ml-2 text-xs text-muted-foreground">Read-only</span>}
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
        ) : (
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
    </tr>
  )
}

function StatusCell({ id }: { id: string }) {
  const { data, error } = useQuery({ ...statusQuery(id), refetchInterval: 30_000 })
  // An error after a success means the cluster went away.
  const color = error ? 'bg-destructive' : !data ? 'bg-muted-foreground' : data.warnings.length ? 'bg-ring' : 'bg-success'
  return (
    <div className="flex items-start gap-2">
      <span className={cn('mt-1.5 size-2 shrink-0 rounded-full', color)} />
      <div>
        {error ? 'Not connected' : data ? `Connected, ${brokerCount(data.brokers)}` : 'Connecting'}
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
