import { keepPreviousData, queryOptions, useMutation, useQueryClient } from '@tanstack/react-query'
import { api } from '@/lib/api'

export interface Connector {
  /** The Kafka Connect cluster it belongs to. */
  connect: string
  name: string
  type: 'source' | 'sink' | ''
  /** The full Java class name. */
  class: string
  /** RUNNING, PAUSED, STOPPED, FAILED, UNASSIGNED or RESTARTING. */
  state: string
  /** True if the connector or one of its tasks failed. */
  failed: boolean
  /** The address of the worker that runs it. */
  worker: string
  tasks: ConnectorTask[]
}

export interface ConnectorTask {
  id: number
  state: string
  worker: string
  /** The Java stack trace of a failure. Left out of lists. */
  trace?: string
}

export interface ConnectorSetting {
  name: string
  value: string
  /** True for a value that looks like a secret. The server does not send it. */
  hidden: boolean
}

export interface ConnectorDetails extends Connector {
  trace: string
  config: ConnectorSetting[]
  topics: string[]
  /** The consumer group of a sink, or empty. */
  group: string
}

export interface ConnectorPage {
  connectors: Connector[]
  total: number
  failed: number
  page: number
  pageSize: number
  /** Which Kafka Connect clusters could not be read, and why. */
  problems: string[]
}

export type Action = 'pause' | 'resume' | 'stop' | 'restart' | 'restart-failed'

const connectorsPath = (cluster: string) => `/clusters/${encodeURIComponent(cluster)}/connectors`
const connectorPath = (cluster: string, connect: string, name: string) =>
  `${connectorsPath(cluster)}/${encodeURIComponent(connect)}/${encodeURIComponent(name)}`

export const connectorsQuery = (cluster: string, q: { search: string; sort: string; page: number }) => {
  const params = new URLSearchParams()
  for (const [name, value] of Object.entries(q)) if (value) params.set(name, `${value}`)
  return queryOptions({
    queryKey: ['cluster', cluster, 'connectors', `${params}`],
    queryFn: ({ signal }) => api<ConnectorPage>(`${connectorsPath(cluster)}?${params}`, { signal }),
    placeholderData: keepPreviousData,
    refetchInterval: 10_000,
    retry: false,
  })
}

export const connectorQuery = (cluster: string, connect: string, name: string) =>
  queryOptions({
    queryKey: ['cluster', cluster, 'connector', connect, name],
    queryFn: ({ signal }) => api<ConnectorDetails>(connectorPath(cluster, connect, name), { signal }),
    refetchInterval: 5_000,
    retry: false,
  })

/** Takes an action for the connector, or the number of a task to restart. */
export function useChangeConnector(cluster: string, connect: string, name: string) {
  const client = useQueryClient()
  const { queryKey } = connectorQuery(cluster, connect, name)
  return useMutation({
    mutationFn: async (action: Action | number) => {
      // An older answer must not replace the new state.
      await client.cancelQueries({ queryKey })
      const path = typeof action === 'number' ? `tasks/${action}/restart` : action
      return api<ConnectorDetails>(`${connectorPath(cluster, connect, name)}/${path}`, { method: 'POST' })
    },
    onSuccess: (data) => {
      client.setQueryData(queryKey, data)
      void client.invalidateQueries({ queryKey: ['cluster', cluster, 'connectors'] })
    },
  })
}
