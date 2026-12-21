import { useQuery } from '@tanstack/react-query'
import { ArrowDown, ArrowUp, Plus } from 'lucide-react'
import { useState } from 'react'
import { Link, useSearchParams } from 'react-router'
import { EmptyState } from '@/components/page'
import { QueryError } from '@/components/query-error'
import { Button } from '@/components/ui/button'
import { Checkbox, Input } from '@/components/ui/field'
import { Table } from '@/components/ui/table'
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
      actions={(cluster) =>
        !cluster.readOnly && (
          <Button onClick={() => setCreating(true)}>
            <Plus />
            Create topic
          </Button>
        )
      }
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

interface ListProps {
  cluster: Cluster
  /** The page that a click on a topic opens. */
  linkTo: 'topics' | 'messages'
}

/** Search, sort and page live in the address, so that links and the back button keep them. */
export function TopicList({ cluster, linkTo }: ListProps) {
  const [params, setParams] = useSearchParams()
  const search = params.get('search') ?? ''
  const sort = params.get('sort') ?? 'name'
  const internal = params.get('internal') === 'true'
  const topics = useQuery(
    topicsQuery(cluster.id, { search: search.trim(), sort, internal, page: Number(params.get('page')) || 1 }),
  )

  const change = (name: string, value: string) =>
    setParams(
      (old) => {
        const next = new URLSearchParams(old)
        if (value) next.set(name, value)
        else next.delete(name)
        if (name !== 'page') next.delete('page')
        return next
      },
      { replace: name !== 'page' },
    )

  if (topics.isError) return <QueryError title="Can't read the topics" query={topics} />
  return (
    <>
      <div className="mb-3 flex flex-wrap items-center gap-x-6 gap-y-3">
        <Input
          data-page-search
          type="search"
          aria-label="Search topics"
          placeholder="Search by name"
          className="max-w-xs"
          value={search}
          onChange={(e) => change('search', e.target.value)}
        />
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
          {cluster.readOnly || linkTo !== 'topics' ? 'Topics show up here once they exist.' : 'Create one to start sending messages.'}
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
          <tr key={t.name}>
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
          </tr>
        ))}
      </tbody>
    </Table>
  )
}

interface SortHeaderProps {
  by: string
  label: string
  /** Aligned right, and sorted from high to low first. */
  numeric?: boolean
  sort: string
  onSort: (sort: string) => void
}

function SortHeader({ by, label, numeric, sort, onSort }: SortHeaderProps) {
  const direction = sort === by ? 'ascending' : sort === `-${by}` ? 'descending' : undefined
  const next = direction === 'descending' || (!direction && !numeric) ? by : `-${by}`
  const Icon = direction === 'ascending' ? ArrowUp : ArrowDown
  return (
    <th scope="col" aria-sort={direction} className={numeric ? 'text-right' : undefined}>
      <button type="button" onClick={() => onSort(next)} className="inline-flex items-center gap-1 hover:text-foreground">
        {label}
        {direction && <Icon aria-hidden="true" className="size-3" />}
      </button>
    </th>
  )
}

function Pages({ page: p, onPage }: { page: TopicPage; onPage: (page: number) => void }) {
  const last = Math.ceil(p.total / p.pageSize)
  if (last <= 1) return null
  return (
    <nav aria-label="Pages" className="mt-4 flex items-center justify-end gap-2">
      <span className="mr-2 text-xs text-muted-foreground tabular-nums">
        Page {formatNumber(p.page)} of {formatNumber(last)}
      </span>
      <Button variant="outline" disabled={p.page <= 1} onClick={() => onPage(p.page - 1)}>
        Previous
      </Button>
      <Button variant="outline" disabled={p.page >= last} onClick={() => onPage(p.page + 1)}>
        Next
      </Button>
    </nav>
  )
}
