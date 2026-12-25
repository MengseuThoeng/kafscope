import { useQuery } from '@tanstack/react-query'
import { useState } from 'react'
import { Link, useNavigate, useParams, useSearchParams } from 'react-router'
import { Fact, Facts } from '@/components/facts'
import { QueryError } from '@/components/query-error'
import { Tab, Tabs } from '@/components/tabs'
import { Button } from '@/components/ui/button'
import { ConfirmDialog } from '@/components/ui/dialog'
import { Input } from '@/components/ui/field'
import { Table } from '@/components/ui/table'
import { useCanChange } from '@/features/auth/api'
import type { Cluster } from '@/features/clusters/api'
import { CurrentCluster } from '@/features/clusters/cluster-label'
import { ClusterPage } from '@/features/clusters/cluster-page'
import { clusterPath } from '@/features/clusters/current-cluster'
import { formatNumber } from '@/lib/format'
import { connectorQuery, useChangeConnector, useDeleteConnector, type Action, type ConnectorDetails, type ConnectorSetting, type ConnectorTask } from './api'
import { ConnectorState, TaskSummary, reasonIn } from './connector-state'
import { direction } from './connectors-page'

export function ConnectorPage() {
  const { connect = '', name = '' } = useParams()
  return (
    <ClusterPage title={name} parent={{ label: 'Connect', page: 'connect' }}>
      {(cluster) => <ConnectorView key={`${cluster.id}/${connect}/${name}`} cluster={cluster} connect={connect} name={name} />}
    </ClusterPage>
  )
}

const confirmations = {
  pause: {
    title: 'Pause this connector?',
    action: 'Pause connector',
    effect: 'It stops moving data but keeps its tasks and its place, so it can continue later.',
  },
  stop: {
    title: 'Stop this connector?',
    action: 'Stop connector',
    effect: 'It stops moving data and shuts down its tasks. Its settings and its place stay, so it can continue later.',
  },
}

const done: Record<Action, string> = {
  pause: 'Paused.',
  resume: 'Resumed.',
  stop: 'Stopped.',
  restart: 'Restarted the connector and its tasks.',
  'restart-failed': 'Restarted what had failed.',
}

function ConnectorView({ cluster, connect, name }: { cluster: Cluster; connect: string; name: string }) {
  const [params] = useSearchParams()
  const canChange = useCanChange(cluster)
  const settings = params.get('tab') === 'settings'
  const connector = useQuery(connectorQuery(cluster.id, connect, name))
  const change = useChangeConnector(cluster.id, connect, name)
  const remove = useDeleteConnector(cluster.id, connect, name)
  const navigate = useNavigate()
  const [confirming, setConfirming] = useState<keyof typeof confirmations>()
  const [deleting, setDeleting] = useState(false)

  if (connector.isError && !connector.data) {
    return (
      <QueryError
        title="Can't read this connector"
        query={connector}
        actions={
          <Button asChild variant="outline">
            <Link to={clusterPath(cluster.id, 'connect')}>All connectors</Link>
          </Button>
        }
      />
    )
  }
  if (!connector.data) {
    return (
      <p role="status" className="py-2 text-muted-foreground">
        Reading the connector
      </p>
    )
  }
  const c = connector.data
  const idle = c.state === 'PAUSED' || c.state === 'STOPPED'
  const close = () => {
    setConfirming(undefined)
    change.reset()
  }
  const confirmation = confirming && confirmations[confirming]
  const restarted = change.variables
  const failedAgain =
    typeof restarted === 'number' ? c.tasks.some((t) => t.id === restarted && t.state === 'FAILED') : c.failed && !idle

  return (
    <>
      <div className="flex flex-wrap items-start justify-between gap-x-8 gap-y-4">
        <Facts>
          <Fact label="State">
            <ConnectorState state={c.state} failed={c.failed} />
          </Fact>
          <Fact label="Tasks">
            <TaskSummary tasks={c.tasks} />
          </Fact>
          <Fact label="Direction">{direction[c.type]}</Fact>
          {cluster.connect.length > 1 && <Fact label="Connect cluster">{c.connect}</Fact>}
          {c.worker && (
            <Fact label="Worker">
              <span className="font-mono text-[13px]">{c.worker}</span>
            </Fact>
          )}
          {c.group && (
            <Fact label="Consumer group">
              <Link
                to={clusterPath(cluster.id, `consumers/${encodeURIComponent(c.group)}`)}
                className="font-mono text-[13px] break-all underline underline-offset-4"
              >
                {c.group}
              </Link>
            </Fact>
          )}
        </Facts>
        {canChange && (
          <div className="flex flex-wrap gap-2">
            {idle ? (
              <Button disabled={change.isPending} onClick={() => change.mutate('resume')}>
                Resume
              </Button>
            ) : (
              <>
                {c.failed && (
                  <Button disabled={change.isPending} onClick={() => change.mutate('restart-failed')}>
                    Restart failed
                  </Button>
                )}
                <Button variant="outline" disabled={change.isPending} onClick={() => change.mutate('restart')}>
                  {c.failed ? 'Restart all' : 'Restart'}
                </Button>
                <Button variant="outline" disabled={change.isPending} onClick={() => setConfirming('pause')}>
                  Pause
                </Button>
              </>
            )}
            {c.state !== 'STOPPED' && (
              <Button variant="outline" disabled={change.isPending} onClick={() => setConfirming('stop')}>
                Stop
              </Button>
            )}
            <Button variant="outline" disabled={change.isPending} onClick={() => setDeleting(true)}>
              Delete
            </Button>
          </div>
        )}
      </div>

      <p role="status" className="leading-relaxed not-empty:mt-4">
        {change.isPending && !confirming && 'Waiting for Kafka Connect'}
        {change.isSuccess &&
          (failedAgain
            ? 'Restarted, but it failed again. Fix the cause first.'
            : typeof change.variables === 'number'
              ? `Restarted task ${change.variables}.`
              : done[change.variables])}
      </p>
      {change.isError && !confirming && (
        <p role="alert" className="mt-4 max-w-[80ch] text-destructive">
          {change.error.message}
        </p>
      )}
      {connector.isError && (
        <p className="mt-4 max-w-[80ch] border-l-2 border-ring pl-3 leading-relaxed">
          This may be out of date. {connector.error.message}
        </p>
      )}
      {c.trace && <Failure title="Why the connector failed" trace={c.trace} />}
      {failures(c.tasks).map(({ ids, trace }) => (
        <Failure key={ids[0]} title={`Why ${ids.length > 1 ? 'tasks' : 'task'} ${ids.join(', ')} failed`} trace={trace} />
      ))}

      <div className="mt-6" />
      <Tabs label="Connector">
        <Tab to="?" label="Tasks" active={!settings} />
        <Tab to="?tab=settings" label="Settings" active={settings} />
      </Tabs>
      {settings ? (
        <Settings
          settings={c.config}
          edit={canChange ? clusterPath(cluster.id, `connect/${encodeURIComponent(connect)}/${encodeURIComponent(name)}/edit`) : undefined}
        />
      ) : (
        <>
          <Tasks
            connector={c}
            onRestart={!canChange || idle ? undefined : (id) => change.mutate(id)}
            busy={change.isPending}
          />
          <Topics clusterId={cluster.id} topics={c.topics} />
        </>
      )}

      {deleting && (
        <ConfirmDialog
          title="Delete this connector?"
          description={
            <>
              This stops it on <CurrentCluster /> and deletes its settings, with any passwords in them.{' '}
              {c.type === 'sink'
                ? 'Topics and what it has already written stay, and so does its consumer group.'
                : 'Topics and their messages stay. Kafka Connect remembers how far it got, so a new connector with the same name continues there.'}
            </>
          }
          typeToConfirm={name}
          action="Delete connector"
          pending={remove.isPending}
          error={remove.error?.message}
          onConfirm={(typed) =>
            remove.mutate(typed, { onSuccess: () => void navigate(clusterPath(cluster.id, 'connect')) })
          }
          onClose={() => {
            setDeleting(false)
            remove.reset()
          }}
        />
      )}
      {confirming && confirmation && (
        <ConfirmDialog
          title={confirmation.title}
          description={
            <>
              This affects <span className="font-mono text-[13px] break-all text-foreground">{name}</span> on{' '}
              <CurrentCluster />. {confirmation.effect}
            </>
          }
          action={confirmation.action}
          pending={change.isPending}
          error={change.error?.message}
          onConfirm={() => change.mutate(confirming, { onSuccess: () => setConfirming(undefined) })}
          onClose={close}
        />
      )}
    </>
  )
}

/** Tasks often fail for the same reason, which is then shown once. */
function failures(tasks: ConnectorTask[]) {
  const byReason = new Map<string, { ids: number[]; trace: string }>()
  for (const { id, trace } of tasks) {
    if (!trace) continue
    const same = byReason.get(reasonIn(trace))
    if (same) same.ids.push(id)
    else byReason.set(reasonIn(trace), { ids: [id], trace })
  }
  return [...byReason.values()]
}

function Failure({ title, trace }: { title: string; trace: string }) {
  return (
    <section className="mt-5 border-l-2 border-destructive pl-3">
      <h2 className="mb-1 font-medium">{title}</h2>
      <p className="max-w-[90ch] leading-relaxed break-words">{reasonIn(trace)}</p>
      <details className="mt-1">
        <summary className="cursor-pointer text-xs text-muted-foreground">Stack trace</summary>
        <pre className="mt-2 max-h-96 overflow-auto rounded-md border bg-background p-3 font-mono text-xs leading-relaxed">
          {trace.trim()}
        </pre>
      </details>
    </section>
  )
}

interface TasksProps {
  connector: ConnectorDetails
  /** Left out where tasks can't be restarted. */
  onRestart?: (id: number) => void
  busy: boolean
}

function Tasks({ connector: c, onRestart, busy }: TasksProps) {
  if (c.tasks.length === 0) {
    return (
      <p className="text-muted-foreground">
        {c.state === 'STOPPED' ? 'A stopped connector has no tasks. Resume it to start them again.' : 'This connector has no tasks yet.'}
      </p>
    )
  }
  return (
    <Table className="min-w-md table-fixed">
      <thead>
        <tr>
          <th scope="col" className="w-16">
            Task
          </th>
          <th scope="col" className="w-48">
            State
          </th>
          <th scope="col">Worker</th>
          {onRestart && (
            <th scope="col" className="w-24">
              <span className="sr-only">Actions</span>
            </th>
          )}
        </tr>
      </thead>
      <tbody>
        {c.tasks.map((t) => (
          <tr key={t.id}>
            <td className="tabular-nums">{t.id}</td>
            <td>
              <ConnectorState state={t.state} />
            </td>
            <td className="font-mono text-[13px] break-all">{t.worker}</td>
            {onRestart && (
              <td className="text-right">
                <Button
                  variant="ghost"
                  className="-my-1.5"
                  aria-label={`Restart task ${t.id}`}
                  disabled={busy}
                  onClick={() => onRestart(t.id)}
                >
                  Restart
                </Button>
              </td>
            )}
          </tr>
        ))}
      </tbody>
    </Table>
  )
}

function Topics({ clusterId, topics }: { clusterId: string; topics: string[] }) {
  if (topics.length === 0) return null
  return (
    <section className="mt-8">
      <h2 className="mb-2 font-medium">Topics it has used</h2>
      <ul className="space-y-1">
        {topics.map((t) => (
          <li key={t}>
            <Link
              to={clusterPath(clusterId, `topics/${encodeURIComponent(t)}`)}
              className="font-mono text-[13px] break-all underline-offset-4 hover:underline"
            >
              {t}
            </Link>
          </li>
        ))}
      </ul>
    </section>
  )
}

/** `edit` is where they can be changed, if the user may. */
function Settings({ settings, edit }: { settings: ConnectorSetting[]; edit?: string }) {
  const [search, setSearch] = useState('')
  const text = search.trim().toLowerCase()
  const shown = settings.filter((s) => s.name.toLowerCase().includes(text) || s.value.toLowerCase().includes(text))
  return (
    <>
      <div className="mb-3 flex flex-wrap items-center gap-x-6 gap-y-3">
        <Input
          data-page-search
          type="search"
          aria-label="Search settings"
          placeholder="Search by name or value"
          className="max-w-xs"
          value={search}
          onChange={(e) => setSearch(e.target.value)}
        />
        <p role="status" className="ml-auto text-xs text-muted-foreground tabular-nums">
          {formatNumber(shown.length)} of {formatNumber(settings.length)}
        </p>
        {edit && (
          <Button asChild variant="outline">
            <Link to={edit}>Edit settings</Link>
          </Button>
        )}
      </div>
      {shown.length === 0 ? (
        <p className="text-muted-foreground">No setting matches.</p>
      ) : (
        <Table className="min-w-xl table-fixed">
          <thead>
            <tr>
              <th scope="col" className="w-2/5">
                Name
              </th>
              <th scope="col">Value</th>
            </tr>
          </thead>
          <tbody>
            {shown.map((s) => (
              <tr key={s.name}>
                <td className="font-mono text-[13px] break-words">{s.name}</td>
                <td className="font-mono text-[13px] break-words">
                  {s.value || (
                    <span className="font-sans text-sm text-muted-foreground">
                      {s.hidden ? 'Hidden, because it may be a secret' : 'Empty'}
                    </span>
                  )}
                </td>
              </tr>
            ))}
          </tbody>
        </Table>
      )}
    </>
  )
}
