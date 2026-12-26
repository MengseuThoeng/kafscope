import { useQuery } from '@tanstack/react-query'
import { Pencil, Plus, Trash2 } from 'lucide-react'
import { useState } from 'react'
import { QueryError } from '@/components/query-error'
import { Button } from '@/components/ui/button'
import { ConfirmDialog, FormDialog } from '@/components/ui/dialog'
import { Field, Input, Select } from '@/components/ui/field'
import { Table } from '@/components/ui/table'
import { clustersQuery } from '@/features/clusters/api'
import { ClusterMark } from '@/features/clusters/cluster-label'
import { ApiError } from '@/lib/api'
import { formatTime } from '@/lib/format'
import { AdminPage } from './admin-page'
import {
  roles,
  sessionQuery,
  usersQuery,
  useRemoveUser,
  useSaveUser,
  useStartSession,
  type ListedUser,
  type Role,
} from './api'
import { passwordHint, RepeatPassword } from './password-dialog'

export function UsersPage() {
  const { data: session } = useQuery({ ...sessionQuery, enabled: false })
  const [editing, setEditing] = useState<ListedUser | 'new'>()
  const on = session?.login
  return (
    <AdminPage
      title={on ? 'Users' : 'Set up login'}
      actions={
        on && (
          <Button onClick={() => setEditing('new')}>
            <Plus />
            Add user
          </Button>
        )
      }
    >
      {on ? <UserList me={session.user?.id} onEdit={setEditing} /> : <SetUpLogin />}
      {editing && <UserDialog user={editing === 'new' ? undefined : editing} onClose={() => setEditing(undefined)} />}
    </AdminPage>
  )
}

function SetUpLogin() {
  const setUp = useStartSession('/setup')
  const [username, setUsername] = useState('')
  const [password, setPassword] = useState('')
  const [repeat, setRepeat] = useState('')
  const [differs, setDiffers] = useState(false)
  const field = setUp.error instanceof ApiError ? setUp.error.field : undefined
  const errorFor = (f: string) => (field === f ? setUp.error?.message : undefined)
  return (
    <div className="max-w-md">
      <p className="mb-5 max-w-[60ch] leading-relaxed text-muted-foreground">
        Login is off, so everyone who opens Kafscope can do everything. Create the first account to turn it on. From then
        on everyone has to sign in, and you add the others here.
      </p>
      <form
        noValidate
        className="space-y-4"
        onSubmit={(e) => {
          e.preventDefault()
          setDiffers(password !== repeat)
          if (password === repeat) setUp.mutate({ username, password })
        }}
      >
        <Field label="Username" hint="You become an admin." error={errorFor('username')}>
          {(control) => (
            <Input
              {...control}
              autoFocus
              autoComplete="username"
              autoCapitalize="none"
              spellCheck={false}
              value={username}
              onChange={(e) => setUsername(e.target.value)}
            />
          )}
        </Field>
        <Field label="New password" hint={passwordHint} error={errorFor('password')}>
          {(control) => (
            <Input
              {...control}
              type="password"
              autoComplete="new-password"
              value={password}
              onChange={(e) => setPassword(e.target.value)}
            />
          )}
        </Field>
        <RepeatPassword value={repeat} onChange={setRepeat} differs={differs && password !== repeat} />
        {setUp.error && !field && (
          <p role="alert" className="text-destructive">
            {setUp.error.message}
          </p>
        )}
        <Button type="submit" disabled={setUp.isPending}>
          Turn on login
        </Button>
      </form>
    </div>
  )
}

function UserList({ me, onEdit }: { me?: string; onEdit: (user: ListedUser) => void }) {
  const users = useQuery(usersQuery)
  const { data: clusters = [] } = useQuery(clustersQuery)
  const [search, setSearch] = useState('')
  const [removing, setRemoving] = useState<ListedUser>()
  const remove = useRemoveUser()

  if (!users.data) return users.isError ? <QueryError title="Can't load the users" query={users} /> : null
  const shown = users.data.filter((u) => u.name.toLowerCase().includes(search.trim().toLowerCase()))
  const close = () => {
    setRemoving(undefined)
    remove.reset()
  }
  return (
    <>
      <Input
        data-page-search
        type="search"
        aria-label="Search users"
        placeholder="Search by name"
        className="mb-4 max-w-xs"
        value={search}
        onChange={(e) => setSearch(e.target.value)}
      />
      {shown.length === 0 ? (
        <p className="text-muted-foreground">No user matches that search.</p>
      ) : (
        <Table className="min-w-lg">
          <thead>
            <tr>
              <th scope="col">Name</th>
              <th scope="col">Role</th>
              <th scope="col">Last seen</th>
              <th scope="col">
                <span className="sr-only">Actions</span>
              </th>
            </tr>
          </thead>
          <tbody>
            {shown.map((u) => (
              <tr key={u.id}>
                <td className="font-medium break-all">
                  {u.name}
                  {u.id === me && <span className="ml-2 text-xs font-normal text-muted-foreground">You</span>}
                  {u.sso && <p className="mt-0.5 text-xs font-normal text-muted-foreground">Single sign-on</p>}
                </td>
                <td className="min-w-40">
                  <span title={roles[u.role].hint}>{roles[u.role].label}</span>
                  {clusters
                    .filter((c) => u.clusters?.[c.id])
                    .map((c) => (
                      <p key={c.id} className="mt-0.5 text-xs text-muted-foreground">
                        <ClusterMark color={c.color} className="mr-1.5" />
                        {c.name}: {roles[u.clusters![c.id]!].label}
                      </p>
                    ))}
                </td>
                <td className="whitespace-nowrap tabular-nums">
                  {u.lastSeen ? (
                    formatTime(Date.parse(u.lastSeen)).slice(0, 16)
                  ) : (
                    <span className="text-muted-foreground">Not signed in</span>
                  )}
                </td>
                <td className="w-0 whitespace-nowrap">
                  <div className="-my-1.5 flex justify-end">
                    <Button variant="ghost" size="icon" aria-label={`Edit ${u.name}`} onClick={() => onEdit(u)}>
                      <Pencil />
                    </Button>
                    <Button
                      variant="ghost"
                      size="icon"
                      aria-label={`Remove ${u.name}`}
                      disabled={u.id === me}
                      onClick={() => setRemoving(u)}
                    >
                      <Trash2 />
                    </Button>
                  </div>
                </td>
              </tr>
            ))}
          </tbody>
        </Table>
      )}
      {removing && (
        <ConfirmDialog
          title={`Remove ${removing.name}?`}
          description={
            removing.sso
              ? 'They are signed out at once, but can come back with single sign-on as a new user. To keep them out, remove their access there. What they did stays in the audit log.'
              : "They are signed out at once and can't sign in anymore. What they did stays in the audit log."
          }
          action="Remove user"
          pending={remove.isPending}
          error={remove.error?.message}
          onConfirm={() => remove.mutate(removing.id, { onSuccess: close })}
          onClose={close}
        />
      )}
    </>
  )
}

/** Easy to read out: without letters and digits that look alike. */
function randomPassword() {
  const letters = 'abcdefghjkmnpqrstuvwxyz23456789' // 31 letters, so a few byte values are skipped
  let out = ''
  while (out.length < 20) {
    for (const n of crypto.getRandomValues(new Uint8Array(32))) {
      if (n < 248 && out.length < 20) out += letters[n % 31]
    }
  }
  return out.match(/.{5}/g)!.join('-')
}

function UserDialog({ user, onClose }: { user?: ListedUser; onClose: () => void }) {
  const save = useSaveUser()
  const { data: session } = useQuery({ ...sessionQuery, enabled: false })
  const groupsDecide = !!user?.sso && !!session?.sso?.groups
  const [username, setUsername] = useState('')
  const [role, setRole] = useState<Role>(user?.role ?? 'viewer')
  const [onClusters, setOnClusters] = useState<Record<string, Role>>(user?.clusters ?? {})
  const [password, setPassword] = useState('')
  const field = save.error instanceof ApiError ? save.error.field : undefined
  const errorFor = (f: string) => (field === f ? save.error?.message : undefined)
  return (
    <FormDialog title={user ? `Edit ${user.name}` : 'Add user'} onClose={onClose}>
      <form
        noValidate
        className="min-h-0 space-y-4 overflow-y-auto p-5"
        onSubmit={(e) => {
          e.preventDefault()
          save.mutate({ id: user?.id, username, role, clusters: role === 'admin' ? {} : onClusters, password }, { onSuccess: onClose })
        }}
      >
        {!user && (
          <Field label="Username" error={errorFor('username')}>
            {(control) => (
              <Input
                {...control}
                autoFocus
                autoComplete="off"
                autoCapitalize="none"
                spellCheck={false}
                value={username}
                onChange={(e) => setUsername(e.target.value)}
              />
            )}
          </Field>
        )}
        <Field
          label="Role"
          hint={groupsDecide ? `Comes from their groups in ${session?.sso?.name} each time they sign in.` : roles[role].hint}
          error={errorFor('role')}
        >
          {(control) => (
            <Select {...control} disabled={groupsDecide} value={role} onChange={(e) => setRole(e.target.value as Role)}>
              {Object.entries(roles).map(([value, { label }]) => (
                <option key={value} value={value}>
                  {label}
                </option>
              ))}
            </Select>
          )}
        </Field>
        {role !== 'admin' && (
          <ClusterRoles value={onClusters} onChange={setOnClusters} error={errorFor('clusters')} />
        )}
        {!user?.sso && (
          <Field
            label={user ? 'New password' : 'Password'}
            hint={
              user
                ? 'Leave empty to keep the password. A new one signs them out everywhere.'
                : 'At least 12 characters. Pass it on safely, and ask them to change it after signing in.'
            }
            error={errorFor('password')}
          >
            {(control) => (
              <div className="flex gap-2">
                {/* Shown as typed, because it has to be passed on. */}
                <Input
                  {...control}
                  autoComplete="off"
                  autoCapitalize="none"
                  spellCheck={false}
                  className="font-mono text-[13px]"
                  value={password}
                  onChange={(e) => setPassword(e.target.value)}
                />
                <Button variant="outline" onClick={() => setPassword(randomPassword())}>
                  Generate
                </Button>
              </div>
            )}
          </Field>
        )}
        {save.error && !field && (
          <p role="alert" className="text-destructive">
            {save.error.message}
          </p>
        )}
        <div className="flex justify-end gap-2 pt-1">
          <Button variant="outline" onClick={onClose}>
            Cancel
          </Button>
          <Button type="submit" disabled={save.isPending}>
            {user ? 'Save changes' : 'Add user'}
          </Button>
        </div>
      </form>
    </FormDialog>
  )
}

interface ClusterRolesProps {
  value: Record<string, Role>
  onChange: (value: Record<string, Role>) => void
  error?: string
}

/** Lets a user have another role on single clusters. */
function ClusterRoles({ value, onChange, error }: ClusterRolesProps) {
  const { data: clusters = [] } = useQuery(clustersQuery)
  if (clusters.length === 0) return null
  const set = (id: string, next: string) => {
    const { [id]: _old, ...others } = value
    onChange(next ? { ...others, [id]: next as Role } : others)
  }
  return (
    <fieldset className="min-w-0 rounded-md border">
      <legend className="sr-only">Role on each cluster</legend>
      <div className="border-b px-3 py-2.5">
        <p aria-hidden="true" className="font-medium">
          Role on each cluster
        </p>
        <p className="mt-0.5 text-xs text-muted-foreground">
          The role above is for clusters that you leave as they are, and for new ones.
        </p>
      </div>
      <ul className="max-h-60 divide-y overflow-y-auto">
        {clusters.map((c) => (
          <li key={c.id} className="flex items-center justify-between gap-3 px-3 py-2">
            <span className="flex min-w-0 items-center">
              <ClusterMark color={c.color} className="mr-2" />
              <span className="min-w-0 break-words">{c.name}</span>
            </span>
            <Select
              aria-label={`Role on ${c.name}`}
              className={value[c.id] ? 'w-36 shrink-0 sm:w-44' : 'w-36 shrink-0 sm:w-44 text-muted-foreground'}
              value={value[c.id] ?? ''}
              onChange={(e) => set(c.id, e.target.value)}
            >
              <option value="">As above</option>
              {(['none', 'viewer', 'editor'] as const).map((r) => (
                <option key={r} value={r}>
                  {roles[r].label}
                </option>
              ))}
            </Select>
          </li>
        ))}
      </ul>
      {error && (
        <p role="alert" className="border-t px-3 py-2 text-xs text-destructive">
          {error}
        </p>
      )}
    </fieldset>
  )
}
