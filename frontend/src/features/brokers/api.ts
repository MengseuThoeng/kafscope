import { queryOptions } from '@tanstack/react-query'
import { api } from '@/lib/api'

export interface Problem {
  topic: string
  partition: number
  /** Null when the partition is offline. */
  leader: number | null
  replicas: number[]
  inSync: number[]
}

export interface Overview {
  clusterId: string
  /** The node that runs the cluster, or null if unknown. It may not be a broker. */
  controller: number | null
  health: 'healthy' | 'degraded' | 'critical'
  topics: number
  internalTopics: number
  partitions: number
  offlinePartitions: number
  underReplicated: number
  /** At most 100. The counts above cover all. */
  problems: Problem[]
}

export interface Broker {
  id: number
  online: boolean
  controller: boolean
  /** Empty for an offline broker. */
  address: string
  rack: string
  version: string
  leaders: number
  replicas: number
  outOfSync: number
  sizeBytes: number | null
}

export interface Config {
  name: string
  value: string | null
  sensitive: boolean
  source: 'default' | 'static' | 'dynamic_broker' | 'dynamic_cluster' | 'topic' | 'group' | 'other'
  /** What applies when a topic or group does not set its own value, or null if Kafka did not tell. */
  default: string | null
}

// Starts with ['cluster', id], so that editing a cluster can reset everything read from it.
const key = (cluster: string, ...rest: unknown[]) => ['cluster', cluster, ...rest]
const path = (cluster: string, rest: string) => `/clusters/${encodeURIComponent(cluster)}/${rest}`

export const overviewQuery = (cluster: string) =>
  queryOptions({
    queryKey: key(cluster, 'overview'),
    queryFn: ({ signal }) => api<Overview>(path(cluster, 'overview'), { signal }),
    refetchInterval: 10_000,
    retry: false,
  })

export const brokersQuery = (cluster: string) =>
  queryOptions({
    queryKey: key(cluster, 'brokers'),
    queryFn: ({ signal }) => api<Broker[]>(path(cluster, 'brokers'), { signal }),
    refetchInterval: 10_000,
    retry: false,
  })

export const brokerConfigsQuery = (cluster: string, broker: string) =>
  queryOptions({
    queryKey: key(cluster, 'brokers', broker, 'configs'),
    queryFn: ({ signal }) =>
      api<Config[]>(path(cluster, `brokers/${encodeURIComponent(broker)}/configs`), { signal }),
    staleTime: 30_000,
    retry: false,
  })
