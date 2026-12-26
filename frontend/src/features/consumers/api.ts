import { keepPreviousData, queryOptions, useMutation, useQueryClient } from '@tanstack/react-query'
import type { Config } from '@/features/brokers/api'
import { api } from '@/lib/api'

export interface Group {
  name: string
  /** Stable, Empty, PreparingRebalance, CompletingRebalance, Assigning, Reconciling or Dead. */
  state: string
  /** "classic", "consumer" or "share", or empty if unknown. */
  type: string
  /** "consumer" for consumers, "connect" for Kafka Connect. */
  protocolType: string
  coordinator: number | null
  members: number
  /** Null if unknown for some partition. */
  lag: number | null
  topics: { name: string; partitions: number; lag: number | null }[]
  /** Why the group could not be read fully. */
  error: string | null
}

export interface Member {
  id: string
  instanceId: string
  clientId: string
  host: string
  assigned: { topic: string; partitions: number[] }[]
}

export interface GroupOffset {
  topic: string
  partition: number
  /** Null if the group has not committed an offset yet. For a share group, all messages before it are done. */
  committed: number | null
  /** The offset of the next message, or null if unknown. */
  end: number | null
  lag: number | null
  /** The member that reads it, or empty. Always empty for share groups, where several can. */
  member: string
}

export interface GroupDetails extends Group {
  assignor: string
  memberList: Member[]
  offsets: GroupOffset[]
}

export interface GroupPage {
  groups: Group[]
  total: number
  page: number
  pageSize: number
}

export interface GroupQuery {
  search?: string
  /** Only the groups that read this topic. */
  topic?: string
  /** name, members or lag, with "-" in front for descending. */
  sort?: string
  page?: number
  pageSize?: number
}

export type ResetTo = 'earliest' | 'latest' | 'offset' | 'time' | 'shift'

export interface Reset {
  /** Left out for all topics of the group. */
  topic?: string
  partition?: number
  to: ResetTo
  offset?: number
  /** ISO 8601. */
  time?: string
  shift?: number
}

export interface OffsetChange {
  topic: string
  partition: number
  current: number | null
  new: number
  /** The asked offset did not exist, so this is the nearest one that does. */
  clamped: boolean
}

const groupsPath = (cluster: string) => `/clusters/${encodeURIComponent(cluster)}/groups`
const groupPath = (cluster: string, group: string) => `${groupsPath(cluster)}/${encodeURIComponent(group)}`

export const groupsQuery = (cluster: string, q: GroupQuery) => {
  const params = new URLSearchParams()
  for (const [name, value] of Object.entries(q)) if (value) params.set(name, `${value}`)
  return queryOptions({
    queryKey: ['cluster', cluster, 'groups', `${params}`],
    queryFn: ({ signal }) => api<GroupPage>(`${groupsPath(cluster)}?${params}`, { signal }),
    placeholderData: keepPreviousData,
    refetchInterval: 10_000,
    retry: false,
  })
}

/** Lag moves all the time, so the page of a group reloads often. */
export const groupQuery = (cluster: string, group: string) =>
  queryOptions({
    queryKey: ['cluster', cluster, 'group', group],
    queryFn: ({ signal }) => api<GroupDetails>(groupPath(cluster, group), { signal }),
    refetchInterval: 5_000,
    retry: false,
  })

export const groupConfigsQuery = (cluster: string, group: string) =>
  queryOptions({
    queryKey: ['cluster', cluster, 'group', group, 'configs'],
    queryFn: ({ signal }) => api<Config[]>(`${groupPath(cluster, group)}/configs`, { signal }),
    staleTime: 30_000,
    retry: false,
  })

export function useAlterGroup(cluster: string, group: string) {
  const client = useQueryClient()
  return useMutation({
    mutationFn: (body: { set?: Record<string, string>; reset?: string[] }) =>
      api<void>(`${groupPath(cluster, group)}/configs`, { method: 'PATCH', body }),
    onSuccess: () => client.invalidateQueries({ queryKey: ['cluster', cluster, 'group', group] }),
  })
}

export const isShare = (group: Pick<Group, 'type'>) => group.type === 'share'

export const usePreviewReset = (cluster: string, group: string) =>
  useMutation({
    mutationFn: (body: Reset) =>
      api<{ changes: OffsetChange[] }>(`${groupPath(cluster, group)}/reset/preview`, { method: 'POST', body }),
  })

export function useResetOffsets(cluster: string, group: string) {
  const client = useQueryClient()
  return useMutation({
    mutationFn: (body: Reset & { confirm: string }) =>
      api<{ changes: OffsetChange[] }>(`${groupPath(cluster, group)}/reset`, { method: 'POST', body }),
    onSuccess: () => void client.invalidateQueries({ queryKey: ['cluster', cluster] }),
  })
}

/** The page of the group has to go away in `onSuccess`, or it asks for the deleted group. */
export function useDeleteGroup(cluster: string, group: string) {
  const client = useQueryClient()
  return useMutation({
    mutationFn: (confirm: string) => api<void>(groupPath(cluster, group), { method: 'DELETE', body: { confirm } }),
    onSuccess: () => {
      client.removeQueries({ queryKey: ['cluster', cluster, 'group', group] })
      void client.invalidateQueries({ queryKey: ['cluster', cluster, 'groups'] })
    },
  })
}
