import { vi } from 'vitest'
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
