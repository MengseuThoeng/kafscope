import { useQuery } from '@tanstack/react-query'
import { useState } from 'react'
import { Link, useNavigate, useParams, useSearchParams } from 'react-router'
import { ConfigTable } from '@/components/config-table'
import { EditSettingDialog } from '@/components/edit-setting'
import { Fact, Facts } from '@/components/facts'
import { QueryError } from '@/components/query-error'
import { Tab, Tabs } from '@/components/tabs'
import { Button } from '@/components/ui/button'
import { ConfirmDialog } from '@/components/ui/dialog'
import { Table } from '@/components/ui/table'
import { ResourceRules } from '@/features/acls/acls-page'
import { useCanChange } from '@/features/auth/api'
import type { Config } from '@/features/brokers/api'
import type { Cluster } from '@/features/clusters/api'
import { CurrentCluster } from '@/features/clusters/cluster-label'
import { ClusterPage } from '@/features/clusters/cluster-page'
import { clusterPath } from '@/features/clusters/current-cluster'
import { explainSetting, formatNumber, plural } from '@/lib/format'
import { cn } from '@/lib/utils'
import { groupConfigsQuery, groupQuery, isShare, useAlterGroup, useDeleteGroup, type Group, type GroupDetails, type GroupOffset, type Member } from './api'
import { GroupState, canChange } from './group-state'
import { Lag } from './lag'
import { LagHistory } from './lag-history'
import { ResetDialog } from './reset-dialog'

export function GroupPage() {
  const { group = '' } = useParams()
  return (
    <ClusterPage title={group} parent={{ label: 'Consumers', page: 'consumers' }}>
      {(cluster) => <GroupView key={`${cluster.id}/${group}`} cluster={cluster} name={group} />}
    </ClusterPage>
  )
}

function GroupView({ cluster, name }: { cluster: Cluster; name: string }) {
  const [params] = useSearchParams()
  const allowed = useCanChange(cluster)
  const tab = params.get('tab') ?? ''
  const group = useQuery(groupQuery(cluster.id, name))
  const [dialog, setDialog] = useState<'reset' | 'delete'>()
  const [moved, setMoved] = useState<number>()

  if (group.isError) {
    return (
      <QueryError
        title="Can't read this consumer group"
        query={group}
        actions={
          <Button asChild variant="outline">
            <Link to={clusterPath(cluster.id, 'consumers')}>All consumer groups</Link>
          </Button>
        }
      />
    )
  }
  if (!group.data) {
    return (
      <p role="status" className="py-2 text-muted-foreground">
        Reading the consumer group
      </p>
    )
  }
  const g = group.data
  const close = () => setDialog(undefined)
  // Kafka gives out partitions only after it could store the state of the group.
  const stuck = isShare(g) && !g.error && g.members > 0 && g.offsets.length === 0 && g.memberList.every((m) => m.assigned.length === 0)

  return (
    <>
      <div className="flex flex-wrap items-start justify-between gap-x-8 gap-y-4">
        <Facts>
          <Fact label="State">
            <GroupState group={g} />
          </Fact>
          <Fact label="Members">{formatNumber(g.members)}</Fact>
          <Fact label="Lag">
            <Lag value={g.lag} />
          </Fact>
          <Fact label="Coordinator">
            {g.coordinator === null ? (
              'Unknown'
            ) : (
              <Link
                to={clusterPath(cluster.id, `brokers/${g.coordinator}`)}
                className="underline-offset-4 hover:underline"
              >
                Broker {g.coordinator}
              </Link>
            )}
          </Fact>
          <Fact label="Protocol">{protocol(g)}</Fact>
        </Facts>
        {!allowed ? null : canChange(g) ? (
          <div className="flex gap-2">
            <Button variant="outline" onClick={() => setDialog('reset')}>
              Reset offsets
            </Button>
            <Button variant="outline" onClick={() => setDialog('delete')}>
              Delete group
            </Button>
          </div>
        ) : (
          <p className="max-w-[40ch] text-xs leading-relaxed text-muted-foreground">
            To reset offsets or delete the group, stop its consumers first. Kafka only changes a group without members.
          </p>
        )}
      </div>
      {g.error && (
        <p role="alert" className="mt-4 max-w-[80ch] border-l-2 border-destructive pl-3 leading-relaxed">
          {g.error}
        </p>
      )}
      {stuck && (
        <p className="mt-4 max-w-[80ch] border-l-2 border-warning pl-3 leading-relaxed">
          Kafka has not given these consumers any partition. Right after the start this is normal. If it stays, check that the topic exists and
          that Kafka could create its internal topic <span className="font-mono text-[13px]">__share_group_state</span>. That needs 3 brokers,
          unless <span className="font-mono text-[13px]">share.coordinator.state.topic.replication.factor</span> is lower.
        </p>
      )}
      <p role="status" className={cn(moved !== undefined && 'mt-4')}>
        {moved !== undefined && `Moved the offsets of ${plural(moved, 'partition')}. Consumers continue from there once they start.`}
      </p>

      <div className="mt-6" />
      <Tabs label="Consumer group">
        <Tab to="?" label="Lag" active={tab === ''} />
        <Tab to="?tab=members" label={`Members (${formatNumber(g.members)})`} active={tab === 'members'} />
        {hasSettings(g) && <Tab to="?tab=settings" label="Settings" active={tab === 'settings'} />}
        <Tab to="?tab=acls" label="ACLs" active={tab === 'acls'} />
      </Tabs>
      {tab === 'acls' ? (
        <ResourceRules cluster={cluster} group={name} />
      ) : tab === 'settings' && hasSettings(g) ? (
        <Settings cluster={cluster} group={g} editable={allowed} />
      ) : tab === 'members' ? (
        <Members members={g.memberList} />
      ) : (
        <>
          <LagHistory clusterId={cluster.id} group={name} />
          <Offsets cluster={cluster} group={g} />
        </>
      )}

      {dialog === 'reset' && (
        <ResetDialog
          clusterId={cluster.id}
          group={g}
          onClose={close}
          onReset={(n) => {
            setMoved(n)
            close()
          }}
        />
      )}
      {dialog === 'delete' && <DeleteDialog clusterId={cluster.id} name={name} share={isShare(g)} onClose={close} />}
    </>
  )
}

function protocol(g: GroupDetails) {
  const kind = { classic: 'Classic', consumer: 'Consumer', share: 'Share' }[g.type] ?? (g.protocolType === 'connect' ? 'Connect' : 'Unknown')
  return g.assignor ? `${kind}, ${g.assignor}` : kind
}

/** Kafka keeps settings only for the newer types of groups. */
const hasSettings = (g: Group) => g.type === 'share' || g.type === 'consumer'

function Settings({ cluster, group, editable }: { cluster: Cluster; group: Group; editable: boolean }) {
  const configs = useQuery(groupConfigsQuery(cluster.id, group.name))
  const alter = useAlterGroup(cluster.id, group.name)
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
      {isShare(group) && <ShareRules configs={configs.data} />}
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

/** What the settings mean for a message, in words. */
function ShareRules({ configs }: { configs: Config[] }) {
  const value = (name: string) => configs.find((c) => c.name === name)?.value ?? ''
  const start = value('share.auto.offset.reset')
  const lock = value('share.record.lock.duration.ms')
  const tries = value('share.delivery.count.limit')
  const dead = value('errors.deadletterqueue.topic.name')
  return (
    <p className="mb-5 max-w-[75ch] leading-relaxed text-muted-foreground">
      {start === 'latest' && 'In a topic that is new to it, the group only gets messages that arrive from then on. '}
      {start === 'earliest' && 'In a topic that is new to it, the group starts at the oldest message. '}
      {lock && `A consumer has ${explainSetting('lock.ms', lock) || `${lock} ms`} to finish a message before another one gets it. `}
      {tries && `After ${tries === '1' ? '1 try' : `${tries} tries`}, or when a consumer rejects it, `}
      {tries && (dead ? <>it goes to <span className="font-mono text-[13px] break-words text-foreground">{dead}</span>.</> : 'it is skipped for good.')}
    </p>
  )
}

function Offsets({ cluster, group }: { cluster: Cluster; group: GroupDetails }) {
  if (group.offsets.length === 0) {
    return <p className="text-muted-foreground">This group has not read any topic yet.</p>
  }
  const share = isShare(group)
  const members = new Map(group.memberList.map((m) => [m.id, m]))
  const byTopic = new Map<string, GroupOffset[]>()
  for (const o of group.offsets) byTopic.set(o.topic, [...(byTopic.get(o.topic) ?? []), o])
  return (
    <div className="space-y-8">
      {share && (
        <p className="max-w-[75ch] leading-relaxed text-muted-foreground">
          The consumers of a share group take messages from the same partitions, like workers on one queue. Lag counts the messages
          that are not done yet, also those that a consumer is working on. Every message before the start offset is done. Kafka moves that offset
          late, so it can be behind even when the lag is 0.
          {group.offsets.some((o) => o.committed === null) && ' Both are unknown until the group gets its first message from a partition.'}
        </p>
      )}
      {[...byTopic].map(([topic, offsets]) => (
        <section key={topic} aria-label={topic}>
          <h2 className="mb-2 flex flex-wrap items-baseline gap-x-3">
            <Link
              to={clusterPath(cluster.id, `topics/${encodeURIComponent(topic)}`)}
              className="font-mono text-[13px] font-medium break-all underline-offset-4 hover:underline"
            >
              {topic}
            </Link>
            <span className="text-xs text-muted-foreground">
              {topicLag(offsets)} behind, over {plural(offsets.length, 'partition')}
            </span>
          </h2>
          <Table className="min-w-xl">
            <thead>
              <tr>
                <th scope="col">Partition</th>
                <th scope="col" className="text-right">
                  Lag
                </th>
                <th scope="col" className="text-right">
                  {share ? 'Start offset' : 'Committed offset'}
                </th>
                <th scope="col" className="text-right">
                  Next offset
                </th>
                <th scope="col">Read by</th>
              </tr>
            </thead>
            <tbody>
              {offsets.map((o) => (
                <tr key={o.partition}>
                  <td className="tabular-nums">{o.partition}</td>
                  <td className="text-right">
                    <Lag value={o.lag} />
                  </td>
                  <td className="text-right font-mono text-[13px]">
                    {o.committed === null ? <span className="font-sans text-muted-foreground">None</span> : formatNumber(o.committed)}
                  </td>
                  <td className="text-right font-mono text-[13px]">
                    {o.end === null ? <span className="font-sans text-muted-foreground">Unknown</span> : formatNumber(o.end)}
                  </td>
                  <td>
                    {share ? <Readers members={readers(group, o)} /> : <Reader member={members.get(o.member)} />}
                  </td>
                </tr>
              ))}
            </tbody>
          </Table>
        </section>
      ))}
    </div>
  )
}

function topicLag(offsets: GroupOffset[]) {
  if (offsets.some((o) => o.lag === null)) return 'Unknown number of messages'
  return plural(offsets.reduce((sum, o) => sum + o.lag!, 0), 'message')
}

const readers = (group: GroupDetails, o: GroupOffset) =>
  group.memberList.filter((m) => m.assigned.some((a) => a.topic === o.topic && a.partitions.includes(o.partition)))

function Readers({ members }: { members: Member[] }) {
  if (members.length < 2) return <Reader member={members[0]} />
  return <span title={members.map((m) => m.clientId || m.id).join(', ')}>{plural(members.length, 'consumer')}</span>
}

function Reader({ member }: { member?: Member }) {
  if (!member) return <span className="text-muted-foreground">No one</span>
  return (
    <span className="break-all">
      <span className="font-mono text-[13px]">{member.clientId || member.id}</span>
      {member.host && (
        <span className="text-muted-foreground">
          {' '}
          on <span className="font-mono text-[13px]">{member.host.replace(/^\//, '')}</span>
        </span>
      )}
    </span>
  )
}

function Members({ members }: { members: Member[] }) {
  if (members.length === 0) {
    return <p className="text-muted-foreground">No consumer is in this group right now.</p>
  }
  return (
    <Table className="min-w-2xl">
      <thead>
        <tr>
          <th scope="col">Client ID</th>
          <th scope="col">Host</th>
          <th scope="col">Partitions</th>
          <th scope="col">Member ID</th>
        </tr>
      </thead>
      <tbody>
        {members.map((m) => (
          <tr key={m.id}>
            <td className="font-mono text-[13px] break-all">
              {m.clientId}
              {m.instanceId && <span className="block text-xs text-muted-foreground">Static ID {m.instanceId}</span>}
            </td>
            <td className="font-mono text-[13px] break-all">{m.host.replace(/^\//, '')}</td>
            <td className="font-mono text-[13px]">
              {m.assigned.length === 0 ? (
                <span className="font-sans text-muted-foreground">None</span>
              ) : (
                m.assigned.map((a) => (
                  <span key={a.topic} className="block">
                    {a.topic} <span className="text-muted-foreground">{a.partitions.join(', ')}</span>
                  </span>
                ))
              )}
            </td>
            <td className="max-w-60 truncate font-mono text-xs text-muted-foreground" title={m.id}>
              {m.id}
            </td>
          </tr>
        ))}
      </tbody>
    </Table>
  )
}

function DeleteDialog({ clusterId, name, share, onClose }: { clusterId: string; name: string; share: boolean; onClose: () => void }) {
  const navigate = useNavigate()
  const remove = useDeleteGroup(clusterId, name)
  return (
    <ConfirmDialog
      title="Delete this consumer group?"
      description={
        <>
          This deletes <span className="font-mono text-[13px] break-all text-foreground">{name}</span> on{' '}
          <CurrentCluster />, with its {share ? 'progress' : 'committed offsets'}. A consumer that joins with this group ID later starts where{' '}
          {share ? "the group's" : 'its own'} settings say, usually at the newest message. You can't undo this.
        </>
      }
      typeToConfirm={name}
      action="Delete group"
      pending={remove.isPending}
      error={remove.error?.message}
      onConfirm={(typed) =>
        remove.mutate(typed, { onSuccess: () => void navigate(clusterPath(clusterId, 'consumers'), { replace: true }) })
      }
      onClose={onClose}
    />
  )
}
