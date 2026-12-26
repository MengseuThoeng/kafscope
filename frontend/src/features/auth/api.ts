import { queryOptions, useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import type { Cluster } from '@/features/clusters/api'
import { api } from '@/lib/api'

export type Role = 'none' | 'viewer' | 'editor' | 'admin'

export const roles: Record<Role, { label: string; hint: string }> = {
  none: { label: 'No access', hint: "Doesn't see the clusters at all." },
  viewer: { label: 'Viewer', hint: 'Sees everything in the clusters, including messages, and can export them.' },
  editor: { label: 'Editor', hint: 'Also sends messages, and changes topics, consumer groups, schemas, connectors and alerts.' },
  admin: { label: 'Admin', hint: 'Also changes ACLs, manages cluster connections, users and notifications, and reads the audit log.' },
}

export interface User {
  id: string
  name: string
  /** For all clusters that are not in `clusters`. */
  role: Role
  /** The roles on single clusters, by ID. An admin has none. */
  clusters?: Record<string, Role>
  /** Signs in with single sign-on, so there is no password here. */
  sso?: boolean
}

export interface ListedUser extends User {
  /** Null for a user without an open session. */
  lastSeen: string | null
}

export interface Session {
  /** False until someone sets up login. Everyone is an admin then. */
  login: boolean
  /** Null if nobody is signed in. */
  user: User | null
  /** Null if it is not set up. With `groups`, the groups of the provider decide about roles. */
  sso?: { name: string; groups: boolean } | null
  /** False if nobody can sign in with a password. */
  password?: boolean
}

export const sessionQuery = queryOptions({
  queryKey: ['session'],
  queryFn: ({ signal }) => api<Session>('/session', { signal }),
  retry: false,
})

export const usersQuery = queryOptions({
  queryKey: ['users'],
  queryFn: ({ signal }) => api<ListedUser[]>('/users', { signal }),
  retry: false,
})

const rank: Record<Role, number> = { none: 0, viewer: 1, editor: 2, admin: 3 }

/**
 * Whether the user may do what `role` can, on one cluster or at all. Leave out the cluster only for what is
 * not about one, such as users. The server checks it too.
 */
export function useCan(role: 'admin'): boolean
export function useCan(role: Role, clusterId: string): boolean
export function useCan(role: Role, clusterId?: string) {
  const { data } = useQuery({ ...sessionQuery, enabled: false })
  if (!data) return false
  if (!data.login) return true
  if (!data.user) return false
  const { role: overall, clusters } = data.user
  const own = overall === 'admin' || clusterId === undefined ? overall : (clusters?.[clusterId] ?? overall)
  return rank[own] >= rank[role]
}

/** Whether the user may change things inside this cluster. */
export function useCanChange(cluster: Cluster) {
  return useCan('editor', cluster.id) && !cluster.readOnly
}

export interface Credentials {
  username: string
  password: string
}

/** Signs in, or sets up login with the first admin. */
export function useStartSession(path: '/session' | '/setup') {
  const client = useQueryClient()
  return useMutation({
    mutationFn: (body: Credentials) => api<Session>(path, { method: 'POST', body }),
    onSuccess: (session) => client.setQueryData(sessionQuery.queryKey, session),
  })
}

/** Keeps how one can sign in. */
export const signedOut = (old?: Session): Session => ({ ...old, login: true, user: null })

export function useSignOut() {
  const client = useQueryClient()
  return useMutation({
    mutationFn: () => api<void>('/session', { method: 'DELETE' }),
    onSuccess: () => client.setQueryData(sessionQuery.queryKey, signedOut),
  })
}

export const useChangePassword = () =>
  useMutation({
    mutationFn: (body: { current: string; password: string }) => api<void>('/session/password', { method: 'PUT', body }),
  })

function useUserChange<T>(mutationFn: (input: T) => Promise<unknown>) {
  const client = useQueryClient()
  return useMutation({
    mutationFn,
    onSuccess: () => {
      // It may be the own account.
      void client.invalidateQueries({ queryKey: sessionQuery.queryKey })
      return client.invalidateQueries({ queryKey: usersQuery.queryKey })
    },
  })
}

export interface UserInput {
  /** Left out for a new user. */
  id?: string
  username: string
  role: Role
  clusters: Record<string, Role>
  /** Empty keeps the password. */
  password: string
}

export const useSaveUser = () =>
  useUserChange(({ id, username, role, clusters, password }: UserInput) =>
    id
      ? api(`/users/${encodeURIComponent(id)}`, { method: 'PATCH', body: { role, clusters, ...(password && { password }) } })
      : api('/users', { method: 'POST', body: { username, role, clusters, password } }),
  )

export const useRemoveUser = () =>
  useUserChange((id: string) => api(`/users/${encodeURIComponent(id)}`, { method: 'DELETE' }))
