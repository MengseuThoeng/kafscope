import { useQuery } from '@tanstack/react-query'
import { useState } from 'react'
import { Link, useNavigate, useParams, useSearchParams } from 'react-router'
import { EditSettingDialog } from '@/components/edit-setting'
import { ConfigTable } from '@/components/config-table'
import { Fact, Facts } from '@/components/facts'
import { QueryError } from '@/components/query-error'
import { Button } from '@/components/ui/button'
import { ConfirmDialog } from '@/components/ui/dialog'
import { StatusDot } from '@/components/ui/status-dot'
import { Tab, Tabs } from '@/components/tabs'
import { Table } from '@/components/ui/table'
import { ResourceRules } from '@/features/acls/acls-page'
import type { Config } from '@/features/brokers/api'
import { useCanChange } from '@/features/auth/api'
import type { Cluster } from '@/features/clusters/api'
import { CurrentCluster } from '@/features/clusters/cluster-label'
import { ClusterPage } from '@/features/clusters/cluster-page'
import { clusterPath } from '@/features/clusters/current-cluster'
import { SendMessageButton } from '@/features/messages/send-message'
import { ApiError } from '@/lib/api'
import { formatBytes, formatNumber, plural } from '@/lib/format'
import { cn } from '@/lib/utils'
import { topicConfigsQuery, topicQuery, useAlterTopic, useDeleteTopic, usePurgeTopic, type Partition } from './api'
import { AddPartitionsDialog } from './add-partitions'
import { TopicGroups } from './topic-groups'
import { TopicState } from './topic-state'

export function TopicPage() {
  const { topic = '' } = useParams()
  return (
    <ClusterPage
      title={topic}
      parent={{ label: 'Topics', page: 'topics' }}
      actions={(cluster) => (
        <>
          <SendMessageButton cluster={cluster} topic={topic} variant="outline" />
          <BrowseButton clusterId={cluster.id} topic={topic} />
        </>
      )}
    >
      {(cluster) => <TopicView key={`${cluster.id}/${topic}`} cluster={cluster} name={topic} />}
    </ClusterPage>
  )
}

/** Shows nothing until it is known that the topic exists. */
function BrowseButton({ clusterId, topic }: { clusterId: string; topic: string }) {
  const { error, isPending } = useQuery({ ...topicQuery(clusterId, topic), refetchInterval: false })
  if (isPending || (error instanceof ApiError && error.code === 'topic_not_found')) return null
  return (
    <Button asChild>
      <Link to={clusterPath(clusterId, `messages/${encodeURIComponent(topic)}`)}>Browse messages</Link>
    </Button>
  )
}

function TopicView({ cluster, name }: { cluster: Cluster; name: string }) {
  const [params] = useSearchParams()
  const tab = params.get('tab') ?? ''
  const topic = useQuery(topicQuery(cluster.id, name))
  const [dialog, setDialog] = useState<'partitions' | 'purge' | 'delete'>()
  const [removed, setRemoved] = useState<number>()
  const canChange = useCanChange(cluster)

  if (topic.isError) {
    return (
      <QueryError
        title="Can't read this topic"
        query={topic}
        actions={
          <Button asChild variant="outline">
            <Link to={clusterPath(cluster.id, 'topics')}>All topics</Link>
          </Button>
        }
      />
    )
  }
  if (!topic.data) {
    return (
      <p role="status" className="py-2 text-muted-foreground">
        Reading the topic
      </p>
    )
  }
  const t = topic.data
  const close = () => setDialog(undefined)

  return (
    <>
      <div className="flex flex-wrap items-start justify-between gap-x-8 gap-y-4">
        <Facts>
          <Fact label="State">
            <TopicState topic={t} />
          </Fact>
          <Fact label="Messages">{messageCount(t.partitionList)}</Fact>
          <Fact label="Partitions">{formatNumber(t.partitions)}</Fact>
          <Fact label="Copies">{t.replication}</Fact>
          <Fact label="Disk used">{t.sizeBytes === null ? 'Unknown' : formatBytes(t.sizeBytes)}</Fact>
        </Facts>
        {t.internal ? (
          <p className="text-xs text-muted-foreground">Internal topic, used by Kafka itself</p>
        ) : !canChange ? null : (
          <div className="flex flex-wrap gap-2">
            <Button variant="outline" onClick={() => setDialog('partitions')}>
              Add partitions
            </Button>
            <Button variant="outline" onClick={() => setDialog('purge')}>
              Purge messages
            </Button>
            <Button variant="outline" onClick={() => setDialog('delete')}>
              Delete topic
            </Button>
          </div>
        )}
      </div>
      <p role="status" className={cn(removed !== undefined && 'mt-4')}>
        {removed !== undefined &&
          (removed === 0 ? 'The topic was already empty.' : `Purged about ${plural(removed, 'message')}. Kafka frees the disk space later.`)}
      </p>

      <div className="mt-6" />
      <Tabs label="Topic">
        <Tab to="?" label="Partitions" active={tab === ''} />
        <Tab to="?tab=consumers" label="Consumer groups" active={tab === 'consumers'} />
        <Tab to="?tab=acls" label="ACLs" active={tab === 'acls'} />
        <Tab to="?tab=settings" label="Settings" active={tab === 'settings'} />
      </Tabs>
      {tab === 'settings' ? (
        <Settings cluster={cluster} name={name} editable={canChange && !t.internal} />
      ) : tab === 'consumers' ? (
        <TopicGroups cluster={cluster} topic={name} />
      ) : tab === 'acls' ? (
        <ResourceRules cluster={cluster} topic={name} />
      ) : (
        <Partitions partitions={t.partitionList} />
      )}

      {dialog === 'partitions' && (
        <AddPartitionsDialog clusterId={cluster.id} topic={name} current={t.partitions} onClose={close} />
      )}
      {dialog === 'purge' && (
        <PurgeDialog
          clusterId={cluster.id}
          name={name}
          onClose={close}
          onPurged={(n) => {
            setRemoved(n)
            close()
          }}
        />
      )}
      {dialog === 'delete' && <DeleteDialog clusterId={cluster.id} name={name} onClose={close} />}
    </>
  )
}


const count = (p: Partition) => (p.start === null || p.end === null ? null : p.end - p.start)

/** Compaction and transactions leave gaps in the offsets, so this can only be an estimate. */
function messageCount(partitions: Partition[]) {
  const counts = partitions.map(count)
  if (counts.includes(null)) return 'Unknown'
  const total = counts.reduce<number>((sum, n) => sum + n!, 0)
  return total === 0 ? '0' : `About ${formatNumber(total)}`
}

function Partitions({ partitions }: { partitions: Partition[] }) {
  const number = (n: number | null) =>
    n === null ? <span className="text-muted-foreground">Unknown</span> : formatNumber(n)
  return (
    <Table className="min-w-2xl">
      <thead>
        <tr>
          <th scope="col">Partition</th>
          <th scope="col">State</th>
          <th scope="col">Leader</th>
          <th scope="col">Copies on brokers</th>
          <th scope="col" className="text-right">
            First offset
          </th>
          <th scope="col" className="text-right">
            Next offset
          </th>
          <th scope="col" className="text-right">
            Disk used
          </th>
        </tr>
      </thead>
      <tbody>
        {partitions.map((p) => {
          const missing = p.replicas.filter((r) => !p.inSync.includes(r))
          return (
            <tr key={p.id}>
              <td className="tabular-nums">{p.id}</td>
              <td className="whitespace-nowrap">
                <span className="flex items-center gap-2">
                  <StatusDot tone={p.leader === null ? 'bad' : missing.length ? 'warning' : 'good'} />
                  {p.leader === null
                    ? 'Offline'
                    : missing.length
                      ? `Not in sync on broker ${missing.join(', ')}`
                      : 'In sync'}
                </span>
              </td>
              <td className="whitespace-nowrap">{p.leader === null ? 'None' : `Broker ${p.leader}`}</td>
              <td className="tabular-nums">{p.replicas.join(', ')}</td>
              <td className="text-right font-mono text-[13px]">{number(p.start)}</td>
              <td className="text-right font-mono text-[13px]">{number(p.end)}</td>
              <td className="text-right whitespace-nowrap tabular-nums">
                {p.sizeBytes === null ? number(null) : formatBytes(p.sizeBytes)}
              </td>
            </tr>
          )
        })}
      </tbody>
    </Table>
  )
}

function Settings({ cluster, name, editable }: { cluster: Cluster; name: string; editable: boolean }) {
  const configs = useQuery(topicConfigsQuery(cluster.id, name))
  const alter = useAlterTopic(cluster.id, name)
  const [editing, setEditing] = useState<Config>()
  if (configs.isError) return <QueryError title="Can't read the settings" query={configs} />
  if (!configs.data) {
    return (
      <p role="status" className="text-muted-foreground">
        Reading settings
      </p>
    )
  }
  return (
    <>
      <ConfigTable configs={configs.data} onEdit={editable ? setEditing : undefined} />
      {editing && (
        <EditSettingDialog
          alter={alter}
          setting={editing}
          onClose={() => {
            setEditing(undefined)
            alter.reset()
          }}
        />
      )}
    </>
  )
}

const TopicName = ({ children }: { children: string }) => (
  <span className="font-mono text-[13px] break-all text-foreground">{children}</span>
)

interface DialogProps {
  clusterId: string
  name: string
  onClose: () => void
}

function PurgeDialog({ clusterId, name, onClose, onPurged }: DialogProps & { onPurged: (removed: number) => void }) {
  const purge = usePurgeTopic(clusterId, name)
  return (
    <ConfirmDialog
      title="Purge all messages?"
      description={
        <>
          This deletes every message that is in <TopicName>{name}</TopicName> on <CurrentCluster /> now. The topic and its settings stay. You
          can't undo this.
        </>
      }
      typeToConfirm={name}
      action="Purge messages"
      pending={purge.isPending}
      error={purge.error?.message}
      onConfirm={(typed) => purge.mutate(typed, { onSuccess: (r) => onPurged(r.removed) })}
      onClose={onClose}
    />
  )
}

function DeleteDialog({ clusterId, name, onClose }: DialogProps) {
  const navigate = useNavigate()
  const remove = useDeleteTopic(clusterId, name)
  return (
    <ConfirmDialog
      title="Delete this topic?"
      description={
        <>
          This deletes <TopicName>{name}</TopicName> on <CurrentCluster />, with all its messages and settings.
          Applications that use it will fail. You can't undo this.
        </>
      }
      typeToConfirm={name}
      action="Delete topic"
      pending={remove.isPending}
      error={remove.error?.message}
      onConfirm={(typed) =>
        remove.mutate(typed, { onSuccess: () => void navigate(clusterPath(clusterId, 'topics'), { replace: true }) })
      }
      onClose={onClose}
    />
  )
}
