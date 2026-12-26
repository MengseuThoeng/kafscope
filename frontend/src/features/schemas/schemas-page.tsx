import { useQuery } from '@tanstack/react-query'
import { Plus } from 'lucide-react'
import { useState } from 'react'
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
import { plural } from '@/lib/format'
import { levels, schemasQuery, schemaTypes } from './api'
import { CompatibilityDialog } from './compatibility-dialog'

export function SchemasPage() {
  return (
    <ClusterPage title="Schemas" actions={(cluster) => cluster.schemaRegistry.url && <NewSchema cluster={cluster} />}>
      {(cluster) => (cluster.schemaRegistry.url ? <SchemaList key={cluster.id} cluster={cluster} /> : <NoRegistry cluster={cluster} />)}
    </ClusterPage>
  )
}

export function NoRegistry({ cluster }: { cluster: Cluster }) {
  const admin = useCan('admin')
  return (
    <EmptyState
      title="This cluster has no Schema Registry address"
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
        'An admin can add the address of a Schema Registry to show its schemas here.'
      ) : cluster.managed ? (
        <>
          {cluster.name} is set by environment variables. Add{' '}
          <span className="font-mono text-[13px] break-all">KAFSCOPE_CLUSTERS_0_SCHEMA_REGISTRY_URL</span> with the number of
          this cluster, and restart Kafscope.
        </>
      ) : (
        'Add the address of a Schema Registry to see its schemas here, and to read Avro and Protobuf messages.'
      )}
    </EmptyState>
  )
}

function NewSchema({ cluster }: { cluster: Cluster }) {
  if (!useCanChange(cluster)) return null
  return (
    <Button asChild>
      <Link to={clusterPath(cluster.id, 'new-schema')}>
        <Plus />
        New schema
      </Link>
    </Button>
  )
}

function SchemaList({ cluster }: { cluster: Cluster }) {
  const [params, change] = useListParams()
  const [editing, setEditing] = useState(false)
  const canChange = useCanChange(cluster)
  const search = params.get('search') ?? ''
  const sort = params.get('sort') ?? 'name'
  const schemas = useQuery(
    schemasQuery(cluster.id, { search: search.trim(), sort, page: Number(params.get('page')) || 1 }),
  )

  if (schemas.isError) return <QueryError title="Can't read the schemas" query={schemas} />
  const data = schemas.data
  const pathOf = (subject: string) => clusterPath(cluster.id, `schemas/${encodeURIComponent(subject)}`)
  return (
    <>
      <div className="mb-3 flex flex-wrap items-center gap-x-6 gap-y-3">
        <SearchField label="Search schemas" value={search} onSearch={(s) => change('search', s)} />
        {data?.compatibility && (
          <p className="flex items-center gap-2 text-muted-foreground">
            <span title={levels[data.compatibility].hint}>
              Default rule: <span className="text-foreground">{levels[data.compatibility].label}</span>
            </span>
            {canChange && (
              <Button variant="ghost" className="-my-1" aria-label="Change the default rule" onClick={() => setEditing(true)}>
                Change
              </Button>
            )}
          </p>
        )}
        <p role="status" className="ml-auto text-xs text-muted-foreground tabular-nums">
          {data ? plural(data.total, 'schema') : 'Reading schemas'}
        </p>
      </div>
      {!data ? null : data.total > 0 ? (
        <>
          <Table className="min-w-lg">
            <thead>
              <tr>
                <SortHeader by="name" label="Schema" sort={sort} onSort={(s) => change('sort', s === 'name' ? '' : s)} />
                <th scope="col">Type</th>
                <th scope="col" className="text-right">
                  Latest version
                </th>
                <th scope="col" className="text-right">
                  Schema ID
                </th>
              </tr>
            </thead>
            <tbody>
              {data.schemas.map((s) => (
                <LinkRow key={s.subject} to={pathOf(s.subject)}>
                  <td>
                    <Link
                      to={pathOf(s.subject)}
                      className="font-mono text-[13px] font-medium break-all underline-offset-4 hover:underline"
                    >
                      {s.subject}
                    </Link>
                  </td>
                  <td className="whitespace-nowrap">{schemaTypes[s.type]}</td>
                  <td className="text-right tabular-nums">{s.version}</td>
                  <td className="text-right tabular-nums">{s.schemaId}</td>
                </LinkRow>
              ))}
            </tbody>
          </Table>
          <Pages page={data} onPage={(n) => change('page', n > 1 ? `${n}` : '')} />
        </>
      ) : search.trim() ? (
        <p className="text-muted-foreground">No schema matches that search.</p>
      ) : (
        <EmptyState title="There are no schemas yet">
          A schema says which fields a message has. Producers often add theirs by themselves when they send the first message.
        </EmptyState>
      )}
      {editing && data && (
        <CompatibilityDialog clusterId={cluster.id} level={data.compatibility} onClose={() => setEditing(false)} />
      )}
    </>
  )
}
