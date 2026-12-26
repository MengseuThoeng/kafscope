import { keepPreviousData, queryOptions, useQuery } from '@tanstack/react-query'
import { Pages, SearchField, useListParams } from '@/components/list'
import { EmptyState } from '@/components/page'
import { QueryError } from '@/components/query-error'
import { StatusDot } from '@/components/ui/status-dot'
import { Table } from '@/components/ui/table'
import { AdminPage } from '@/features/auth/admin-page'
import { api } from '@/lib/api'
import { formatNumber, formatTime } from '@/lib/format'

export interface AuditEvent {
  id: number
  time: string
  /** Empty if login was off. */
  user: string
  /** Such as `topic.delete`. */
  action: string
  cluster: string
  target: string
  details: string
  /** Empty if it worked. */
  error: string
}

export interface AuditPage {
  events: AuditEvent[]
  total: number
  page: number
  pageSize: number
}

const auditQuery = (search: string, page: number) => {
  const params = new URLSearchParams()
  if (search) params.set('search', search)
  params.set('page', `${page}`)
  return queryOptions({
    queryKey: ['audit', `${params}`],
    queryFn: ({ signal }) => api<AuditPage>(`/audit?${params}`, { signal }),
    placeholderData: keepPreviousData,
    refetchInterval: 15_000,
    retry: false,
  })
}

const actions: Record<string, string> = {
  'topic.create': 'Create topic',
  'topic.delete': 'Delete topic',
  'topic.purge': 'Purge topic',
  'topic.partitions': 'Add partitions',
  'topic.settings': 'Change topic settings',
  'group.settings': 'Change group settings',
  'group.reset': 'Reset offsets',
  'group.delete': 'Delete consumer group',
  'message.send': 'Send message',
  'message.resend': 'Send back dead letters',
  'message.export': 'Export messages',
  'schema.add': 'Add schema version',
  'schema.compatibility': 'Change compatibility rule',
  'schema.delete': 'Delete schema',
  'acl.add': 'Add permissions',
  'acl.remove': 'Remove permissions',
  'connector.create': 'Create connector',
  'connector.update': 'Change connector',
  'connector.delete': 'Delete connector',
  'connector.pause': 'Pause connector',
  'connector.resume': 'Resume connector',
  'connector.stop': 'Stop connector',
  'connector.restart': 'Restart connector',
  'connector.restart-failed': 'Restart failed tasks',
  'connector.restart-task': 'Restart connector task',
  'alert.create': 'Add alert',
  'alert.update': 'Edit alert',
  'alert.delete': 'Remove alert',
  'notifications.update': 'Set up notifications',
  'notifications.delete': 'Stop notifications',
  'cluster.create': 'Add cluster',
  'cluster.update': 'Edit cluster',
  'cluster.delete': 'Remove cluster',
  'user.create': 'Add user',
  'user.role': 'Change role',
  'user.password': 'Change password',
  'user.delete': 'Remove user',
  'login.on': 'Turn on login',
  'session.start': 'Sign in',
}

export function AuditLogPage() {
  return (
    <AdminPage title="Audit log">
      <AuditLog />
    </AdminPage>
  )
}

function AuditLog() {
  const [params, change] = useListParams()
  const search = params.get('search') ?? ''
  const audit = useQuery(auditQuery(search.trim(), Number(params.get('page')) || 1))
  if (audit.isError) return <QueryError title="Can't read the audit log" query={audit} />
  return (
    <>
      <div className="mb-3 flex flex-wrap items-center gap-x-6 gap-y-3">
        <SearchField
          label="Search the audit log"
          placeholder="Search by user, topic or cluster"
          value={search}
          onSearch={(s) => change('search', s)}
        />
        <p role="status" className="ml-auto text-xs text-muted-foreground tabular-nums">
          {audit.data ? (audit.data.total === 1 ? '1 entry' : `${formatNumber(audit.data.total)} entries`) : 'Reading the audit log'}
        </p>
      </div>
      {!audit.data ? null : audit.data.total > 0 ? (
        <>
          <Table className="min-w-2xl">
            <thead>
              <tr>
                <th scope="col">Time</th>
                <th scope="col">User</th>
                <th scope="col">Action</th>
                <th scope="col">On</th>
                <th scope="col">Cluster</th>
                <th scope="col">Details</th>
              </tr>
            </thead>
            <tbody>
              {audit.data.events.map((e) => (
                <tr key={e.id}>
                  <td className="font-mono text-[13px] whitespace-nowrap">{formatTime(Date.parse(e.time)).slice(0, 19)}</td>
                  <td className="max-w-40 truncate" title={e.user}>
                    {e.user || <span className="text-muted-foreground">Login off</span>}
                  </td>
                  <td className="whitespace-nowrap">{actions[e.action] ?? e.action}</td>
                  <td className={/^(topic|group|message|connector|schema|acl)\./.test(e.action) ? 'font-mono min-w-32 text-[13px] break-all' : 'break-all'}>
                    {e.target}
                  </td>
                  <td>{e.cluster}</td>
                  <td className="max-w-96 leading-relaxed break-words">
                    {e.error && (
                      <span className="flex items-baseline gap-2">
                        <StatusDot tone="bad" />
                        <span>Failed: {e.error}</span>
                      </span>
                    )}
                    {e.details}
                  </td>
                </tr>
              ))}
            </tbody>
          </Table>
          <Pages page={audit.data} onPage={(n) => change('page', n > 1 ? `${n}` : '')} />
        </>
      ) : search.trim() ? (
        <p className="text-muted-foreground">No entry matches that search.</p>
      ) : (
        <EmptyState title="Nothing has been changed yet">
          Every change that someone makes with Kafscope shows up here, and also exports and sign-ins.
        </EmptyState>
      )}
    </>
  )
}
