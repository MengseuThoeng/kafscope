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
  /** True for a value that looks like a secret. It is empty, or has "hidden" in place of the password. */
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

/** A kind of connector that a Kafka Connect cluster can run. */
export interface Plugin {
  class: string
  type: 'source' | 'sink'
  version: string
}

export interface SettingDefinition {
  name: string
  /** A readable name, or empty. */
  label: string
  /** As in Kafka, such as STRING, INT, BOOLEAN, LIST or PASSWORD. */
  type: string
  required: boolean
  default: string | null
  importance: 'HIGH' | 'MEDIUM' | 'LOW'
  help: string
  /** Suggestions. */
  values: string[]
}

/** `keep` leaves the value as it is, for secrets that were not shown. */
export interface NewSetting {
  name: string
  value?: string
  keep?: boolean
}

export interface SettingProblem {
  /** Empty if it is about all of them. */
  setting: string
  message: string
}

const pluginsPath = (cluster: string, connect: string) =>
  `/clusters/${encodeURIComponent(cluster)}/connect/${encodeURIComponent(connect)}/plugins`

export const pluginsQuery = (cluster: string, connect: string) =>
  queryOptions({
    queryKey: ['cluster', cluster, 'connect-plugins', connect],
    queryFn: ({ signal }) => api<Plugin[]>(pluginsPath(cluster, connect), { signal }),
    staleTime: 60_000,
    retry: false,
  })

export const definitionsQuery = (cluster: string, connect: string, className: string) =>
  queryOptions({
    queryKey: ['cluster', cluster, 'connect-plugins', connect, className],
    queryFn: ({ signal }) =>
      api<SettingDefinition[]>(`${pluginsPath(cluster, connect)}/${encodeURIComponent(className)}/settings`, { signal }),
    staleTime: 5 * 60_000,
    retry: false,
  })

export interface ConnectorInput {
  connect: string
  name: string
  settings: NewSetting[]
}

/** Checks the settings, and then saves them unless `onlyCheck` is set. Returns what is wrong with them. */
export function useSaveConnector(cluster: string, exists: boolean) {
  const client = useQueryClient()
  return useMutation({
    mutationFn: async ({ connect, name, settings, onlyCheck }: ConnectorInput & { onlyCheck: boolean }) => {
      const parent = `${connectorsPath(cluster)}/${encodeURIComponent(connect)}`
      const path = exists ? connectorPath(cluster, connect, name) : parent
      const body = exists ? { settings } : { name, settings }
      const { problems } = await api<{ problems: SettingProblem[] }>(`${path}/check`, { method: 'POST', body })
      if (onlyCheck || problems.length > 0) return problems
      const { queryKey } = connectorQuery(cluster, connect, name)
      await client.cancelQueries({ queryKey })
      client.setQueryData(queryKey, await api<ConnectorDetails>(path, { method: exists ? 'PUT' : 'POST', body }))
      void client.invalidateQueries({ queryKey: ['cluster', cluster, 'connectors'] })
      return problems
    },
  })
}

export function useDeleteConnector(cluster: string, connect: string, name: string) {
  const client = useQueryClient()
  return useMutation({
    mutationFn: (confirm: string) =>
      api<void>(connectorPath(cluster, connect, name), { method: 'DELETE', body: { confirm } }),
    onSuccess: () => {
      client.removeQueries({ queryKey: connectorQuery(cluster, connect, name).queryKey })
      return client.invalidateQueries({ queryKey: ['cluster', cluster, 'connectors'] })
    },
  })
}
