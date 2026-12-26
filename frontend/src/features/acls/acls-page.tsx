import { useQuery } from '@tanstack/react-query'
import { Plus } from 'lucide-react'
import { useState } from 'react'
import { Pages, SearchField, useListParams } from '@/components/list'
import { EmptyState } from '@/components/page'
import { QueryError } from '@/components/query-error'
import { Button } from '@/components/ui/button'
import { Select } from '@/components/ui/field'
import type { Cluster } from '@/features/clusters/api'
import { ClusterPage } from '@/features/clusters/cluster-page'
import { formatNumber, plural } from '@/lib/format'
import { AddDialog } from './add-dialog'
import { resources, rulesQuery } from './api'
import { RuleTable, useCanChangeRules } from './rule-table'

export function AclsPage() {
  return (
    <ClusterPage title="ACLs" actions={(cluster) => <AddButton cluster={cluster} />}>
      {(cluster) => <RuleList key={cluster.id} cluster={cluster} />}
    </ClusterPage>
  )
}

interface AddButtonProps {
  cluster: Cluster
  topic?: string
  group?: string
}

/** Hidden until it is known that the cluster checks permissions. */
function AddButton({ cluster, topic, group }: AddButtonProps) {
  const canChange = useCanChangeRules(cluster)
  const [adding, setAdding] = useState(false)
  const { data } = useQuery(rulesQuery(cluster.id, { pageSize: 1 }))
  if (!canChange || !data || data.off) return null
  return (
    <>
      <Button variant={topic || group ? 'outline' : 'default'} onClick={() => setAdding(true)}>
        <Plus />
        Add permissions
      </Button>
      {adding && <AddDialog clusterId={cluster.id} topic={topic} group={group} onClose={() => setAdding(false)} />}
    </>
  )
}

function Off({ cluster }: { cluster: Cluster }) {
  return (
    <EmptyState title="This cluster does not check permissions">
      Everyone who can connect to {cluster.name} can read and change everything in it. To use ACLs, set{' '}
      <span className="font-mono text-[13px]">authorizer.class.name</span> and{' '}
      <span className="font-mono text-[13px]">super.users</span> on the brokers and restart them.
    </EmptyState>
  )
}

function RuleList({ cluster }: { cluster: Cluster }) {
  const [params, change] = useListParams()
  const search = params.get('search') ?? ''
  const resource = params.get('resource') ?? ''
  const sort = params.get('sort') ?? 'principal'
  const rules = useQuery(
    rulesQuery(cluster.id, { search: search.trim(), resource, sort, page: Number(params.get('page')) || 1 }),
  )
  if (rules.isError) return <QueryError title="Can't read the ACLs" query={rules} />
  const data = rules.data
  if (data?.off) return <Off cluster={cluster} />
  return (
    <>
      <div className="mb-3 flex flex-wrap items-center gap-3">
        <SearchField label="Search ACLs" placeholder="Search by user or resource" value={search} onSearch={(s) => change('search', s)} />
        <Select aria-label="Resource" className="w-auto" value={resource} onChange={(e) => change('resource', e.target.value)}>
          <option value="">All resources</option>
          {Object.entries(resources).map(([value, { label }]) => (
            <option key={value} value={value}>
              {label}
            </option>
          ))}
        </Select>
        <p role="status" className="ml-auto text-xs text-muted-foreground tabular-nums">
          {data ? plural(data.total, 'rule') : 'Reading ACLs'}
        </p>
      </div>
      {!data ? null : data.total > 0 ? (
        <>
          <RuleTable cluster={cluster} rules={data.rules} sort={sort} onSort={(s) => change('sort', s === 'principal' ? '' : s)} />
          <Pages page={data} onPage={(p) => change('page', p > 1 ? `${p}` : '')} />
        </>
      ) : search || resource ? (
        <EmptyState title="No rule matches">Try another part of the user, topic or group name.</EmptyState>
      ) : (
        <EmptyState title="There are no ACLs yet">
          Without them, only Kafka's super users get in, unless the brokers let everyone in until there are some.
        </EmptyState>
      )}
    </>
  )
}

/** The rules that count for one topic or consumer group, for a tab on its page. */
export function ResourceRules({ cluster, topic, group }: AddButtonProps) {
  const kind = topic === undefined ? 'consumer group' : 'topic'
  const rules = useQuery(
    rulesQuery(cluster.id, { resource: topic === undefined ? 'GROUP' : 'TOPIC', name: topic ?? group, pageSize: 200 }),
  )
  if (rules.isError) return <QueryError title="Can't read the ACLs" query={rules} />
  if (!rules.data) {
    return (
      <p role="status" className="text-muted-foreground">
        Reading ACLs
      </p>
    )
  }
  const { off, total, rules: list } = rules.data
  if (off) return <Off cluster={cluster} />
  return (
    <>
      <div className="mb-3 flex flex-wrap items-center justify-between gap-3">
        <p className="max-w-[70ch] text-muted-foreground">
          {total > 0
            ? `Everything that counts for this ${kind}, also rules for a part of its name. Super users are not listed.`
            : `No rule counts for this ${kind}. Only super users can use it, unless the brokers let everyone in until there is one.`}
        </p>
        <AddButton cluster={cluster} topic={topic} group={group} />
      </div>
      {total > 0 && <RuleTable cluster={cluster} rules={list} />}
      {total > list.length && (
        <p className="mt-3 text-xs text-muted-foreground">Shows the first {formatNumber(list.length)} rules.</p>
      )}
    </>
  )
}
