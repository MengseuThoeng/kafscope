import { queryOptions, useMutation, useQueryClient } from '@tanstack/react-query'
import { api } from '@/lib/api'
import { formatNumber, plural } from '@/lib/format'

export interface RuleInput {
  /** A group name in which * stands for any text. */
  group: string
  /** Fires above this many messages. */
  lag: number
  minutes: number
}

export interface Rule extends RuleInput {
  id: string
}

export interface Alert {
  id: number
  rule: string
  group: string
  limit: number
  minutes: number
  lag: number
  peak: number
  started: string
  /** Null while it is firing. */
  ended: string | null
}

export interface Alerts {
  /** Lag is not recorded, so no alert can fire. */
  off: boolean
  /** Why the cluster can't be checked right now, or empty. */
  problem: string
  rules: Rule[]
  firing: Alert[]
  past: Alert[]
}

export type Format = 'slack' | 'discord' | 'json'

export interface Notifications {
  /** Empty if notifications are not sent anywhere. */
  host: string
  format: Format | ''
  /** Why the last one could not be sent, or empty. */
  problem: string
}

export interface Webhook {
  url: string
  format: Format
}

const alertsPath = (cluster: string) => `/clusters/${encodeURIComponent(cluster)}/alerts`

export const alertsQuery = (cluster: string) =>
  queryOptions({
    queryKey: ['cluster', cluster, 'alerts'],
    queryFn: ({ signal }) => api<Alerts>(alertsPath(cluster), { signal }),
    refetchInterval: 30_000,
    retry: false,
  })

export const notificationsQuery = queryOptions({
  queryKey: ['notifications'],
  queryFn: ({ signal }) => api<Notifications>('/notifications', { signal }),
  refetchInterval: 60_000,
  retry: false,
})

export function useSaveRule(cluster: string) {
  const client = useQueryClient()
  return useMutation({
    mutationFn: ({ id, ...body }: RuleInput & { id?: string }) =>
      id
        ? api<Rule>(`${alertsPath(cluster)}/${encodeURIComponent(id)}`, { method: 'PUT', body })
        : api<Rule>(alertsPath(cluster), { method: 'POST', body }),
    onSuccess: () => client.invalidateQueries({ queryKey: alertsQuery(cluster).queryKey }),
  })
}

export function useRemoveRule(cluster: string) {
  const client = useQueryClient()
  return useMutation({
    mutationFn: (id: string) => api<void>(`${alertsPath(cluster)}/${encodeURIComponent(id)}`, { method: 'DELETE' }),
    onSuccess: () => client.invalidateQueries({ queryKey: alertsQuery(cluster).queryKey }),
  })
}

/** Leave out the webhook to stop sending notifications. */
export function useSaveNotifications() {
  const client = useQueryClient()
  return useMutation({
    mutationFn: (body: Webhook | undefined) => api<void>('/notifications', body ? { method: 'PUT', body } : { method: 'DELETE' }),
    onSuccess: () => client.invalidateQueries({ queryKey: notificationsQuery.queryKey }),
  })
}

/** An empty URL tests the saved webhook. */
export const useTestNotifications = () =>
  useMutation({ mutationFn: (body: Webhook) => api<void>('/notifications/test', { method: 'POST', body }) })

/** Whether a rule covers this group. `*` stands for any text. */
export function covers(rule: Rule, group: string) {
  const parts = rule.group.split('*').map((p) => p.replace(/[.*+?^${}()|[\]\\]/g, '\\$&'))
  return new RegExp(`^${parts.join('.*')}$`, 's').test(group)
}

export const limitText = (messages: number, minutes: number) =>
  `More than ${plural(messages, 'message')} behind${minutes > 0 ? ` for ${formatNumber(minutes)} ${minutes === 1 ? 'minute' : 'minutes'}` : ''}`
