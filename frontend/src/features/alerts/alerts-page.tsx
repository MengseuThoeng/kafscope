import { useQuery } from '@tanstack/react-query'
import { Pencil, Plus, Trash2 } from 'lucide-react'
import { useState, type ReactNode } from 'react'
import { Link } from 'react-router'
import { EmptyState } from '@/components/page'
import { QueryError } from '@/components/query-error'
import { Button } from '@/components/ui/button'
import { ConfirmDialog } from '@/components/ui/dialog'
import { StatusDot } from '@/components/ui/status-dot'
import { Table } from '@/components/ui/table'
import { useCan } from '@/features/auth/api'
import type { Cluster } from '@/features/clusters/api'
import { ClusterPage } from '@/features/clusters/cluster-page'
import { clusterPath } from '@/features/clusters/current-cluster'
import { Lag } from '@/features/consumers/lag'
import { formatTime } from '@/lib/format'
import { alertsQuery, limitText, notificationsQuery, useRemoveRule, type Alert, type Rule } from './api'
import { NotificationsDialog } from './notifications-dialog'
import { RuleDialog } from './rule-dialog'

export function AlertsPage() {
  const [editing, setEditing] = useState<Rule | 'new'>()
  return (
    <ClusterPage title="Alerts" actions={(cluster) => <AddAlert cluster={cluster} onAdd={() => setEditing('new')} />}>
      {(cluster) => (
        <>
          <AlertsView cluster={cluster} onEdit={setEditing} />
          {editing && (
            <RuleDialog
              clusterId={cluster.id}
              rule={editing === 'new' ? undefined : editing}
              onClose={() => setEditing(undefined)}
            />
          )}
        </>
      )}
    </ClusterPage>
  )
}

function AddAlert({ cluster, onAdd }: { cluster: Cluster; onAdd: () => void }) {
  if (!useCan('editor', cluster.id)) return null
  return (
    <Button onClick={onAdd}>
      <Plus />
      Add alert
    </Button>
  )
}

const minute = (time: string) => formatTime(Date.parse(time)).slice(0, 16)

function Section({ title, children }: { title: string; children: ReactNode }) {
  return (
    <section aria-label={title} className="mt-8">
      <h2 className="mb-2 text-base font-semibold">{title}</h2>
      {children}
    </section>
  )
}

function AlertsView({ cluster, onEdit }: { cluster: Cluster; onEdit: (rule: Rule) => void }) {
  const alerts = useQuery(alertsQuery(cluster.id))
  const editor = useCan('editor', cluster.id)
  const admin = useCan('admin')
  const [removing, setRemoving] = useState<Rule>()
  const remove = useRemoveRule(cluster.id)

  if (!alerts.data) return alerts.isError ? <QueryError title="Can't load the alerts" query={alerts} /> : null
  const { off, problem, rules, firing, past } = alerts.data
  if (off) {
    return (
      <EmptyState title="Alerts are turned off">
        Kafscope doesn't record consumer lag, because <span className="font-mono text-[13px]">KAFSCOPE_LAG_DAYS</span> is
        0. Set it to 7, for example, and restart Kafscope.
      </EmptyState>
    )
  }
  const close = () => {
    setRemoving(undefined)
    remove.reset()
  }
  return (
    <>
      {problem && (
        <p role="alert" className="mb-5 max-w-[80ch] border-l-2 border-destructive pl-3 leading-relaxed">
          Kafscope can't check the consumer groups right now, so no new alert can fire. {problem}
        </p>
      )}
      {rules.length === 0 ? (
        <EmptyState title="Find out when consumers fall behind">
          {editor
            ? 'Add an alert with a limit for the lag. Kafscope checks every minute, also while nobody has it open.'
            : 'Nobody has added an alert for this cluster yet. That takes an editor.'}
        </EmptyState>
      ) : (
        <>
          <section aria-label="Firing now">
            <h2 className="mb-2 text-base font-semibold">Firing now</h2>
            {firing.length === 0 ? (
              <p className="flex items-center gap-2">
                {!problem && <StatusDot tone="good" />}
                No consumer group is over its limit.
              </p>
            ) : (
              <AlertTable cluster={cluster} alerts={firing} />
            )}
          </section>
          <Section title="Alert rules">
            <Table className="min-w-lg">
              <thead>
                <tr>
                  <th scope="col">Consumer group</th>
                  <th scope="col">Alerts when</th>
                  <th scope="col">
                    <span className="sr-only">Actions</span>
                  </th>
                </tr>
              </thead>
              <tbody>
                {rules.map((r) => (
                  <tr key={r.id}>
                    <td className="font-mono text-[13px] break-all">
                      {r.group === '*' ? <span className="font-sans text-sm">All groups</span> : r.group}
                    </td>
                    <td>{limitText(r.lag, r.minutes)}</td>
                    <td className="w-0 whitespace-nowrap">
                      {editor && (
                        <div className="-my-1.5 flex justify-end">
                          <Button variant="ghost" size="icon" aria-label={`Edit the alert for ${r.group}`} onClick={() => onEdit(r)}>
                            <Pencil />
                          </Button>
                          <Button
                            variant="ghost"
                            size="icon"
                            aria-label={`Remove the alert for ${r.group}`}
                            onClick={() => setRemoving(r)}
                          >
                            <Trash2 />
                          </Button>
                        </div>
                      )}
                    </td>
                  </tr>
                ))}
              </tbody>
            </Table>
          </Section>
        </>
      )}
      {admin && <NotificationsLine />}
      {past.length > 0 && (
        <Section title="Ended">
          <AlertTable cluster={cluster} alerts={past} ended />
        </Section>
      )}
      {removing && (
        <ConfirmDialog
          title={`Remove the alert for ${removing.group === '*' ? 'all groups' : removing.group}?`}
          description={`${limitText(removing.lag, removing.minutes)}. This also removes what this alert has reported so far.`}
          action="Remove alert"
          pending={remove.isPending}
          error={remove.error?.message}
          onConfirm={() => remove.mutate(removing.id, { onSuccess: close })}
          onClose={close}
        />
      )}
    </>
  )
}

function AlertTable({ cluster, alerts, ended = false }: { cluster: Cluster; alerts: Alert[]; ended?: boolean }) {
  return (
    <Table className="min-w-2xl">
      <thead>
        <tr>
          <th scope="col">Consumer group</th>
          {!ended && (
            <th scope="col" className="text-right">
              Lag now
            </th>
          )}
          <th scope="col" className="text-right">
            Highest lag
          </th>
          <th scope="col">Limit</th>
          <th scope="col">Since</th>
          {ended && <th scope="col">Until</th>}
        </tr>
      </thead>
      <tbody>
        {alerts.map((a) => (
          <tr key={a.id}>
            <td className="min-w-48 break-all">
              <span className="flex items-baseline gap-2.5">
                {!ended && <StatusDot tone="bad" />}
                <Link
                  to={clusterPath(cluster.id, `consumers/${encodeURIComponent(a.group)}`)}
                  className="font-mono text-[13px] font-medium underline-offset-4 hover:underline"
                >
                  {a.group}
                </Link>
              </span>
            </td>
            {!ended && (
              <td className="text-right">
                <Lag value={a.lag} />
              </td>
            )}
            <td className="text-right">
              <Lag value={a.peak} />
            </td>
            <td>{limitText(a.limit, a.minutes)}</td>
            <td className="whitespace-nowrap tabular-nums">{minute(a.started)}</td>
            {ended && <td className="whitespace-nowrap tabular-nums">{minute(a.ended!)}</td>}
          </tr>
        ))}
      </tbody>
    </Table>
  )
}

function NotificationsLine() {
  const { data } = useQuery(notificationsQuery)
  const [open, setOpen] = useState(false)
  if (!data) return null
  return (
    <Section title="Notifications">
      <div className="flex flex-wrap items-center gap-x-4 gap-y-2">
        <p>
          {data.host ? (
            <>
              Sent to <span className="font-mono text-[13px] break-all">{data.host}</span>.
            </>
          ) : (
            'Alerts only show up here. Send them to Slack, Discord or your own service too.'
          )}
        </p>
        <Button variant="outline" onClick={() => setOpen(true)}>
          {data.host ? 'Change' : 'Set up notifications'}
        </Button>
      </div>
      {data.problem && (
        <p role="alert" className="mt-3 max-w-[80ch] border-l-2 border-destructive pl-3 leading-relaxed">
          The last notification was not sent. {data.problem}
        </p>
      )}
      {open && <NotificationsDialog current={data} onClose={() => setOpen(false)} />}
    </Section>
  )
}
