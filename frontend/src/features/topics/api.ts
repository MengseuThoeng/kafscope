import { keepPreviousData, queryOptions, useMutation, useQueryClient } from '@tanstack/react-query'
import type { Config } from '@/features/brokers/api'
import { api } from '@/lib/api'

export interface Topic {
  name: string
  internal: boolean
  partitions: number
  replication: number
  /** Partitions without a leader. */
  offline: number
  /** Other partitions that lack an in-sync copy. */
  underReplicated: number
  /** Over all copies, or null if unknown. */
  sizeBytes: number | null
}

export interface Partition {
  id: number
  /** Null when the partition is offline. */
  leader: number | null
  replicas: number[]
  inSync: number[]
  /** The oldest offset, or null if unknown. */
  start: number | null
  /** The offset of the next message, or null if unknown. */
  end: number | null
  sizeBytes: number | null
}

export interface TopicDetails extends Topic {
  partitionList: Partition[]
}

export interface TopicPage {
  topics: Topic[]
  total: number
  page: number
  pageSize: number
}

export interface TopicQuery {
  search?: string
  internal?: boolean
  /** With "-" in front for descending. */
  sort?: string
  page?: number
  pageSize?: number
}

export interface NewTopic {
  name: string
  /** Left out to use the default of the cluster. */
  partitions?: number
  replication?: number
  configs: Record<string, string>
}

const topicsPath = (cluster: string) => `/clusters/${encodeURIComponent(cluster)}/topics`
const topicPath = (cluster: string, topic: string) => `${topicsPath(cluster)}/${encodeURIComponent(topic)}`
const topicKey = (cluster: string, topic: string) => ['cluster', cluster, 'topic', topic]

export const topicsQuery = (cluster: string, q: TopicQuery) => {
  const params = new URLSearchParams()
  for (const [name, value] of Object.entries(q)) if (value) params.set(name, `${value}`)
  return queryOptions({
    queryKey: ['cluster', cluster, 'topics', `${params}`],
    queryFn: ({ signal }) => api<TopicPage>(`${topicsPath(cluster)}?${params}`, { signal }),
    // The old rows stay until the new ones arrive.
    placeholderData: keepPreviousData,
    refetchInterval: 10_000,
    retry: false,
  })
}

export const topicQuery = (cluster: string, topic: string) =>
  queryOptions({
    queryKey: [...topicKey(cluster, topic), 'details'],
    queryFn: ({ signal }) => api<TopicDetails>(topicPath(cluster, topic), { signal }),
    refetchInterval: 10_000,
    retry: false,
  })

export const topicConfigsQuery = (cluster: string, topic: string) =>
  queryOptions({
    queryKey: [...topicKey(cluster, topic), 'configs'],
    queryFn: ({ signal }) => api<Config[]>(`${topicPath(cluster, topic)}/configs`, { signal }),
    staleTime: 30_000,
    retry: false,
  })

/** Reloads everything that shows cluster state, without waiting for it. */
function useRefresh(cluster: string) {
  const client = useQueryClient()
  return () => void client.invalidateQueries({ queryKey: ['cluster', cluster] })
}

export function useCreateTopic(cluster: string) {
  const refresh = useRefresh(cluster)
  return useMutation({
    mutationFn: (body: NewTopic) => api<{ name: string }>(topicsPath(cluster), { method: 'POST', body }),
    onSuccess: refresh,
  })
}

/** The page of the topic has to go away in `onSuccess`, or it asks for the deleted topic. */
export function useDeleteTopic(cluster: string, topic: string) {
  const client = useQueryClient()
  return useMutation({
    mutationFn: (confirm: string) => api<void>(topicPath(cluster, topic), { method: 'DELETE', body: { confirm } }),
    onSuccess: () => {
      client.removeQueries({ queryKey: topicKey(cluster, topic) })
      for (const list of ['topics', 'overview', 'brokers']) {
        void client.invalidateQueries({ queryKey: ['cluster', cluster, list] })
      }
    },
  })
}

export function usePurgeTopic(cluster: string, topic: string) {
  const refresh = useRefresh(cluster)
  return useMutation({
    mutationFn: (confirm: string) =>
      api<{ removed: number }>(`${topicPath(cluster, topic)}/purge`, { method: 'POST', body: { confirm } }),
    onSuccess: refresh,
  })
}

/** `total` is the new number of partitions, not how many to add. */
export function useSetPartitions(cluster: string, topic: string) {
  const refresh = useRefresh(cluster)
  return useMutation({
    mutationFn: (total: number) =>
      api<void>(`${topicPath(cluster, topic)}/partitions`, { method: 'POST', body: { total } }),
    onSuccess: refresh,
  })
}

export function useAlterTopic(cluster: string, topic: string) {
  const refresh = useRefresh(cluster)
  return useMutation({
    mutationFn: (body: { set?: Record<string, string>; reset?: string[] }) =>
      api<void>(`${topicPath(cluster, topic)}/configs`, { method: 'PATCH', body }),
    onSuccess: refresh,
  })
}
