import { infiniteQueryOptions, queryOptions, useMutation, useQueryClient } from '@tanstack/react-query'
import { api, request } from '@/lib/api'

/** Has either `text` or, for binary data, `base64`. */
export interface Data {
  text?: string
  base64?: string
  /** The full length in bytes. */
  size: number
  /** True if this is only the start. */
  truncated: boolean
  /** For data that starts with a schema ID, if the cluster has a Schema Registry. */
  decoded?: Decoded
}

/** Has either `text` or a `problem` that says why not. */
export interface Decoded {
  schemaId: number
  type?: 'avro' | 'protobuf' | 'json'
  /** JSON, or only the text if the data is a single one. */
  text?: string
  truncated: boolean
  problem?: string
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
  /** For a dead letter: what its headers say about the failure. */
  failure?: Failure
}

export interface Failure {
  /** Where the message came from. Empty if unknown, like the other texts. */
  topic: string
  partition: number | null
  offset: number | null
  error: string
  /** The full class name. */
  exception: string
  /** The consumer group or connector that gave up. */
  consumer: string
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

export interface Resend {
  messages: { partition: number; offset: number }[]
  /** Empty for the topic that each message came from. */
  to: string
}

export interface ResendResult {
  targets: { topic: string; messages: number }[]
  notSent: { partition: number; offset: number; reason: string }[]
  removedHeaders: string[]
}

export const resendPreviewQuery = (cluster: string, topic: string, body: Resend) =>
  queryOptions({
    queryKey: ['cluster', cluster, 'resend', topic, body],
    queryFn: ({ signal }) =>
      api<ResendResult>(`${messagesPath(cluster, topic)}/resend/preview`, { method: 'POST', body, signal }),
    // Always checked again, because topics can change.
    gcTime: 0,
    retry: false,
    refetchOnWindowFocus: false,
  })

export function useResend(cluster: string, topic: string) {
  const client = useQueryClient()
  return useMutation({
    mutationFn: (body: Resend) => api<ResendResult>(`${messagesPath(cluster, topic)}/resend`, { method: 'POST', body }),
    // The messages on screen stay the same, so they are not read again.
    onSuccess: () =>
      void client.invalidateQueries({
        predicate: ({ queryKey: [scope, id, kind] }) =>
          scope === 'cluster' && id === cluster && kind !== 'messages' && kind !== 'resend',
      }),
  })
}

export interface Exported {
  file: Blob
  name: string
  messages: number
  scanned: number
  stopped: MessagePage['stopped']
  /** How many offline partitions were left out. */
  unavailable: number
}

/** Reads messages into a file. `query` holds the parameters of Browse. */
export async function exportMessages(
  cluster: string,
  topic: string,
  { query, format, limit }: { query: string; format: 'json' | 'csv'; limit: string },
  signal: AbortSignal,
): Promise<Exported> {
  const params = new URLSearchParams(query)
  params.set('format', format)
  params.set('limit', limit)
  const res = await request(`${messagesPath(cluster, topic)}/export?${params}`, { signal })
  const count = (name: string) => Number(res.headers.get(`Kafscope-${name}`))
  return {
    file: await res.blob(),
    name: res.headers.get('Content-Disposition')?.match(/filename="(.+)"/)?.[1] ?? `messages.${format}`,
    messages: count('Messages'),
    scanned: count('Scanned'),
    stopped: res.headers.get('Kafscope-Stopped') as Exported['stopped'],
    unavailable: count('Unavailable'),
  }
}
