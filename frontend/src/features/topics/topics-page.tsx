import { useQuery } from '@tanstack/react-query'
import { Plus } from 'lucide-react'
import { useState } from 'react'
import { Link } from 'react-router'
import { LinkRow, Pages, SearchField, SortHeader, useListParams } from '@/components/list'
import { EmptyState } from '@/components/page'
import { QueryError } from '@/components/query-error'
import { Button } from '@/components/ui/button'
import { Checkbox } from '@/components/ui/field'
import { Table } from '@/components/ui/table'
import { useCanChange } from '@/features/auth/api'
import type { Cluster } from '@/features/clusters/api'
import { ClusterPage } from '@/features/clusters/cluster-page'
import { clusterPath } from '@/features/clusters/current-cluster'
import { formatBytes, formatNumber, plural } from '@/lib/format'
import { topicsQuery, type TopicPage } from './api'
import { CreateTopicDialog } from './create-topic'
import { TopicState } from './topic-state'

export function TopicsPage() {
  const [creating, setCreating] = useState(false)
  return (
    <ClusterPage
      title="Topics"
      actions={(cluster) => <CreateTopic cluster={cluster} onCreate={() => setCreating(true)} />}
    >
      {(cluster) => (
        <>
          <TopicList key={cluster.id} cluster={cluster} linkTo="topics" />
          {creating && !cluster.readOnly && (
            <CreateTopicDialog clusterId={cluster.id} onClose={() => setCreating(false)} />
          )}
        </>
      )}
    </ClusterPage>
  )
}

function CreateTopic({ cluster, onCreate }: { cluster: Cluster; onCreate: () => void }) {
  if (!useCanChange(cluster)) return null
  return (
    <Button onClick={onCreate}>
      <Plus />
      Create topic
    </Button>
  )
}

interface ListProps {
  cluster: Cluster
  /** The page that a click on a topic opens. */
  linkTo: 'topics' | 'messages'
}

export function TopicList({ cluster, linkTo }: ListProps) {
  const [params, change] = useListParams()
  const canChange = useCanChange(cluster)
  const search = params.get('search') ?? ''
  const sort = params.get('sort') ?? 'name'
  const internal = params.get('internal') === 'true'
  const topics = useQuery(
    topicsQuery(cluster.id, { search: search.trim(), sort, internal, page: Number(params.get('page')) || 1 }),
  )

  if (topics.isError) return <QueryError title="Can't read the topics" query={topics} />
  return (
    <>
      <div className="mb-3 flex flex-wrap items-center gap-x-6 gap-y-3">
        <SearchField label="Search topics" value={search} onSearch={(s) => change('search', s)} />
        <Checkbox
          label="Show internal topics"
          checked={internal}
          onChange={(e) => change('internal', e.target.checked ? 'true' : '')}
        />
        <p role="status" className="ml-auto text-xs text-muted-foreground tabular-nums">
          {topics.data ? plural(topics.data.total, 'topic') : 'Reading topics'}
        </p>
      </div>
      {!topics.data ? null : topics.data.total > 0 ? (
        <>
          <TopicTable
            pathOf={(topic) => clusterPath(cluster.id, `${linkTo}/${encodeURIComponent(topic)}`)}
            page={topics.data}
            sort={sort}
            onSort={(s) => change('sort', s === 'name' ? '' : s)}
          />
          <Pages page={topics.data} onPage={(n) => change('page', n > 1 ? `${n}` : '')} />
        </>
      ) : search.trim() ? (
        <p className="text-muted-foreground">No topic matches that search.</p>
      ) : (
        <EmptyState title="This cluster has no topics yet">
          {!canChange || linkTo !== 'topics' ? 'Topics show up here once they exist.' : 'Create one to start sending messages.'}
        </EmptyState>
      )}
    </>
  )
}

interface TableProps {
  pathOf: (topic: string) => string
  page: TopicPage
  sort: string
  onSort: (sort: string) => void
}

function TopicTable({ pathOf, page, sort, onSort }: TableProps) {
  const header = { sort, onSort }
  return (
    <Table className="min-w-2xl">
      <thead>
        <tr>
          <SortHeader {...header} by="name" label="Topic" />
          <th scope="col">State</th>
          <SortHeader {...header} by="partitions" label="Partitions" numeric />
          <th scope="col" className="text-right">
            Copies
          </th>
          <SortHeader {...header} by="size" label="Disk used" numeric />
        </tr>
      </thead>
      <tbody>
        {page.topics.map((t) => (
          <LinkRow key={t.name} to={pathOf(t.name)}>
            <td>
              <Link
                to={pathOf(t.name)}
                className="font-mono text-[13px] font-medium break-all underline-offset-4 hover:underline"
              >
                {t.name}
              </Link>
              {t.internal && <span className="ml-2 text-xs text-muted-foreground">Internal</span>}
            </td>
            <td>
              <TopicState topic={t} />
            </td>
            <td className="text-right tabular-nums">{formatNumber(t.partitions)}</td>
            <td className="text-right tabular-nums">{t.replication}</td>
            <td className="text-right whitespace-nowrap tabular-nums">
              {t.sizeBytes === null ? <span className="text-muted-foreground">Unknown</span> : formatBytes(t.sizeBytes)}
            </td>
          </LinkRow>
        ))}
      </tbody>
    </Table>
  )
}
