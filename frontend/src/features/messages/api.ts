import { infiniteQueryOptions, queryOptions, useMutation, useQueryClient } from '@tanstack/react-query'
import { api } from '@/lib/api'

/** Has either `text` or, for binary data, `base64`. */
export interface Data {
  text?: string
  base64?: string
  /** The full length in bytes. */
  size: number
  /** True if this is only the start. */
  truncated: boolean
}

export interface Message {
  partition: number
  offset: number
  /** In milliseconds. */
  timestamp: number
  key: Data | null
  /** Null for a deletion in a compacted topic. */
  value: Data | null
  headers: { key: string; value: Data | null }[]
}

export interface MessagePage {
  messages: Message[]
  /** Why this page is not longer. */
  stopped: 'limit' | 'end' | 'scan_limit' | 'timeout'
  scanned: number
  next: string | null
  /** Offline partitions that were left out. */
  unavailable: number[]
}

export type From = 'newest' | 'oldest' | 'offset' | 'time'

const messagesPath = (cluster: string, topic: string) =>
  `/clusters/${encodeURIComponent(cluster)}/topics/${encodeURIComponent(topic)}/messages`

/** `query` holds the parameters of the API, except for the cursor. */
export const messagesQuery = (cluster: string, topic: string, query: string) =>
  infiniteQueryOptions({
    queryKey: ['cluster', cluster, 'messages', topic, query],
    queryFn: ({ pageParam, signal }) => {
      const params = new URLSearchParams(query)
      if (pageParam) params.set('cursor', pageParam)
      return api<MessagePage>(`${messagesPath(cluster, topic)}?${params}`, { signal })
    },
    initialPageParam: '',
    getNextPageParam: (page) => page.next ?? undefined,
    // Messages load when the user asks for them, never in the background.
    staleTime: Infinity,
    gcTime: 0,
    retry: false,
  })

export const messageQuery = (cluster: string, topic: string, m: Message) =>
  queryOptions({
    queryKey: ['cluster', cluster, 'message', topic, m.partition, m.offset],
    queryFn: ({ signal }) =>
      api<Message>(`${messagesPath(cluster, topic)}/${m.partition}/${m.offset}`, { signal }),
    staleTime: Infinity,
    retry: false,
  })

/** Text, or base64 for binary data. null is sent as null. */
export type OutData = { text: string } | { base64: string } | null

export interface Outgoing {
  /** null lets the key choose, as Kafka's own producer does. */
  partition: number | null
  key: OutData
  value: OutData
  headers: { key: string; value: OutData }[]
}

export interface Sent {
  partition: number
  offset: number
  timestamp: number
}

/** New offsets show on the topic and in Browse at once. */
export function useSendMessage(cluster: string, topic: string) {
  const client = useQueryClient()
  return useMutation({
    mutationFn: (body: Outgoing) =>
      api<Sent>(`/clusters/${encodeURIComponent(cluster)}/topics/${encodeURIComponent(topic)}/messages`, {
        method: 'POST',
        body,
      }),
    onSuccess: () => void client.invalidateQueries({ queryKey: ['cluster', cluster] }),
  })
}
