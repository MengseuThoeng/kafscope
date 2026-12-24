import { queryOptions, useMutation, useQueryClient } from '@tanstack/react-query'
import { api } from '@/lib/api'

export type Mechanism = '' | 'PLAIN' | 'SCRAM-SHA-256' | 'SCRAM-SHA-512'

export type ClusterColor = 'red' | 'orange' | 'green' | 'blue' | 'purple'

export interface Cluster {
  id: string
  name: string
  bootstrapServers: string[]
  readOnly: boolean
  /** Marks the cluster everywhere in the UI. */
  color: ClusterColor | ''
  /** Set by environment variables, so it can't be edited here. */
  managed: boolean
  tls: { enabled: boolean; skipVerify: boolean; caCert: string; clientCert: string; hasClientKey: boolean }
  sasl: { mechanism: Mechanism; username: string; hasPassword: boolean }
  /** `url` is empty if the cluster has none. */
  schemaRegistry: { url: string; username: string; hasPassword: boolean }
  /** The Kafka Connect clusters that work with this one. */
  connect: { name: string; url: string; username: string; hasPassword: boolean }[]
}

/** Leave out `clientKey` or a `password` to keep the saved one. */
export interface ClusterRequest {
  name: string
  bootstrapServers: string[]
  readOnly: boolean
  color: ClusterColor | ''
  tls: { enabled: boolean; skipVerify: boolean; caCert: string; clientCert: string; clientKey?: string }
  sasl: { mechanism: Mechanism; username: string; password?: string }
  schemaRegistry: { url: string; username: string; password?: string }
  connect: { name: string; url: string; username: string; password?: string }[]
}

export interface ClusterStatus {
  clusterId: string
  brokers: number
  warnings: string[]
  /** True if the cluster has a Schema Registry and it answered. */
  schemaRegistry: boolean
  /** True if the cluster has Kafka Connect and all of it answered. */
  connect: boolean
}

export const clustersQuery = queryOptions({
  queryKey: ['clusters'],
  queryFn: ({ signal }) => api<Cluster[]>('/clusters', { signal }),
  staleTime: 30_000,
})

// Not under ['clusters'], so that refreshing the list does not reconnect to every cluster.
export const statusQuery = (id: string) =>
  queryOptions({
    queryKey: ['cluster-status', id],
    queryFn: ({ signal }) => api<ClusterStatus>(`/clusters/${encodeURIComponent(id)}/status`, { signal }),
    staleTime: 15_000,
    // The server already waits for slow brokers.
    retry: false,
  })

export function useSaveCluster(id: string | undefined) {
  const client = useQueryClient()
  return useMutation({
    mutationFn: (body: ClusterRequest) =>
      id
        ? api<Cluster>(`/clusters/${encodeURIComponent(id)}`, { method: 'PUT', body })
        : api<Cluster>('/clusters', { method: 'POST', body }),
    onSuccess: async (saved) => {
      // Connects again with the new settings.
      void client.resetQueries({ queryKey: ['cluster-status', saved.id] })
      client.removeQueries({ queryKey: ['cluster', saved.id] })
      await client.invalidateQueries({ queryKey: clustersQuery.queryKey })
    },
  })
}

export const useTestCluster = (id: string | undefined) =>
  useMutation({
    mutationFn: (body: ClusterRequest) =>
      api<ClusterStatus>('/clusters/test', { method: 'POST', body: { id: id ?? '', ...body } }),
  })

export function useRemoveCluster() {
  const client = useQueryClient()
  return useMutation({
    mutationFn: (id: string) => api<void>(`/clusters/${encodeURIComponent(id)}`, { method: 'DELETE' }),
    onSuccess: async (_, id) => {
      // The list first, or a row that is still on screen asks for the removed cluster.
      await client.invalidateQueries({ queryKey: clustersQuery.queryKey })
      client.removeQueries({ queryKey: ['cluster-status', id] })
      client.removeQueries({ queryKey: ['cluster', id] })
    },
  })
}
