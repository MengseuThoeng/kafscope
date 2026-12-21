import { vi } from 'vitest'
import type { Broker, Config, Overview } from '@/features/brokers/api'
import type { Cluster, ClusterRequest } from '@/features/clusters/api'

export const cluster = (over: Partial<Cluster> = {}): Cluster => ({
  id: 'c1',
  name: 'Local',
  bootstrapServers: ['kafka:9092'],
  readOnly: false,
  managed: false,
  tls: { enabled: false, skipVerify: false, caCert: '', clientCert: '', hasClientKey: false },
  sasl: { mechanism: '', username: '', hasPassword: false },
  ...over,
})

export const overview = (over: Partial<Overview> = {}): Overview => ({
  clusterId: 'k',
  controller: 1,
  health: 'healthy',
  topics: 4,
  internalTopics: 1,
  partitions: 63,
  offlinePartitions: 0,
  underReplicated: 0,
  problems: [],
  ...over,
})

export const broker = (over: Partial<Broker> = {}): Broker => ({
  id: 1,
  online: true,
  controller: false,
  address: 'kafka:9092',
  rack: '',
  version: 'v4.1',
  leaders: 63,
  replicas: 63,
  outOfSync: 0,
  sizeBytes: 1536,
  ...over,
})

const configs: Config[] = [
  { name: 'log.dirs', value: '/data', sensitive: false, source: 'static' },
  { name: 'log.retention.hours', value: '168', sensitive: false, source: 'default' },
  { name: 'ssl.key.password', value: null, sensitive: true, source: 'default' },
]

type Reply = { status?: number; body?: unknown }

/** Replaces fetch with a small Kafscope server. `replies` overrides routes such as `GET /clusters/c1/status`. */
export function startServer(clusters: Cluster[], replies: Record<string, Reply> = {}) {
  const requests: { route: string; body?: ClusterRequest }[] = []
  vi.stubGlobal(
    'fetch',
    vi.fn(async (url: string, init?: RequestInit) => {
      const route = `${init?.method ?? 'GET'} ${url.replace('/api/v1', '')}`
      const body = init?.body ? JSON.parse(init.body as string) : undefined
      requests.push({ route, body })

      const reply = replies[route]
      if (reply) return Response.json(reply.body, { status: reply.status })
      if (route === 'GET /health') return Response.json({ status: 'ok', version: 'v1' })
      if (route === 'GET /clusters') return Response.json(clusters)
      if (route.endsWith('/status') || route === 'POST /clusters/test') {
        return Response.json({ clusterId: 'k', brokers: 1, warnings: [] })
      }
      if (route.endsWith('/overview')) return Response.json(overview())
      if (route.endsWith('/brokers')) return Response.json([broker({ controller: true })])
      if (route.endsWith('/configs')) return Response.json(configs)
      if (route === 'POST /clusters') {
        clusters.push(cluster({ id: 'new', name: body.name }))
        return Response.json(clusters.at(-1), { status: 201 })
      }
      const index = clusters.findIndex((c) => route.endsWith(`/clusters/${c.id}`))
      if (route.startsWith('PUT') && index >= 0) return Response.json(clusters[index])
      if (route.startsWith('DELETE') && index >= 0) {
        clusters.splice(index, 1)
        return new Response(null, { status: 204 })
      }
      throw new Error(`unexpected request: ${route}`)
    }),
  )
  return requests
}
