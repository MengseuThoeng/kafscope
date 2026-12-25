import { vi } from 'vitest'
import type { Broker, Config, Overview } from '@/features/brokers/api'
import type { Cluster } from '@/features/clusters/api'
import type { Connector, ConnectorDetails, ConnectorPage } from '@/features/connect/api'
import type { Group, GroupDetails, GroupPage } from '@/features/consumers/api'
import type { Message, MessagePage } from '@/features/messages/api'
import type { Topic, TopicDetails, TopicPage } from '@/features/topics/api'

export const cluster = (over: Partial<Cluster> = {}): Cluster => ({
  id: 'c1',
  name: 'Local',
  bootstrapServers: ['kafka:9092'],
  readOnly: false,
  color: '',
  managed: false,
  tls: { enabled: false, skipVerify: false, caCert: '', clientCert: '', hasClientKey: false },
  sasl: { mechanism: '', username: '', hasPassword: false },
  schemaRegistry: { url: '', username: '', hasPassword: false },
  connect: [],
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
  { name: 'log.dirs', value: '/data', sensitive: false, source: 'static', default: null },
  { name: 'log.retention.hours', value: '168', sensitive: false, source: 'default', default: null },
  { name: 'ssl.key.password', value: null, sensitive: true, source: 'default', default: null },
]

export const topic = (over: Partial<Topic> = {}): Topic => ({
  name: 'orders',
  internal: false,
  partitions: 1,
  replication: 1,
  offline: 0,
  underReplicated: 0,
  sizeBytes: 2048,
  ...over,
})

export const topicPage = (topics: Topic[], over: Partial<TopicPage> = {}): TopicPage => ({
  topics,
  total: topics.length,
  page: 1,
  pageSize: 50,
  ...over,
})

export const topicDetails = (over: Partial<TopicDetails> = {}): TopicDetails => ({
  ...topic(),
  partitionList: [{ id: 0, leader: 1, replicas: [1], inSync: [1], start: 100, end: 1600, sizeBytes: 2048 }],
  ...over,
})

const text = (value: string) => ({ text: value, size: value.length, truncated: false })

export const message = (offset: number, value: string, over: Partial<Message> = {}): Message => ({
  partition: 0,
  offset,
  timestamp: 1_700_000_000_000 + offset,
  key: text(`key-${offset}`),
  value: text(value),
  headers: [],
  ...over,
})

export const messagePage = (messages: Message[], over: Partial<MessagePage> = {}): MessagePage => ({
  messages,
  stopped: 'end',
  scanned: messages.length,
  next: null,
  unavailable: [],
  ...over,
})

export const group = (over: Partial<Group> = {}): Group => ({
  name: 'billing',
  state: 'Stable',
  type: 'classic',
  protocolType: 'consumer',
  coordinator: 1,
  members: 1,
  lag: 12,
  topics: [{ name: 'orders', partitions: 2, lag: 12 }],
  error: null,
  ...over,
})

export const groupPage = (groups: Group[], over: Partial<GroupPage> = {}): GroupPage => ({
  groups,
  total: groups.length,
  page: 1,
  pageSize: 50,
  ...over,
})

/** Partition 0 is 10 behind, partition 1 has no committed offset. */
export const groupDetails = (over: Partial<GroupDetails> = {}): GroupDetails => ({
  ...group(),
  assignor: 'range',
  memberList: [
    { id: 'm-1', instanceId: '', clientId: 'billing-app', host: '/10.0.0.7', assigned: [{ topic: 'orders', partitions: [0, 1] }] },
  ],
  offsets: [
    { topic: 'orders', partition: 0, committed: 90, end: 100, lag: 10, member: 'm-1' },
    { topic: 'orders', partition: 1, committed: null, end: 2, lag: 2, member: 'm-1' },
  ],
  ...over,
})

export const connector = (over: Partial<Connector> = {}): Connector => ({
  connect: 'main',
  name: 'orders-sink',
  type: 'sink',
  class: 'io.example.JdbcSinkConnector',
  state: 'RUNNING',
  failed: false,
  worker: 'connect:8083',
  tasks: [{ id: 0, state: 'RUNNING', worker: 'connect:8083' }],
  ...over,
})

export const connectorPage = (connectors: Connector[], over: Partial<ConnectorPage> = {}): ConnectorPage => ({
  connectors,
  total: connectors.length,
  failed: connectors.filter((c) => c.failed).length,
  page: 1,
  pageSize: 50,
  problems: [],
  ...over,
})

export const connectorDetails = (over: Partial<ConnectorDetails> = {}): ConnectorDetails => ({
  ...connector(),
  trace: '',
  config: [
    { name: 'connection.password', value: '', hidden: true },
    { name: 'topics', value: 'orders', hidden: false },
  ],
  topics: ['orders'],
  group: 'connect-orders-sink',
  ...over,
})

type Reply = { status?: number; body?: unknown }

/** Replaces fetch with a small Kafscope server. `replies` overrides routes such as `GET /clusters/c1/status`. */
export function startServer(clusters: Cluster[], replies: Record<string, Reply> = {}) {
  const requests: { route: string; body?: any }[] = []
  vi.stubGlobal(
    'fetch',
    vi.fn(async (url: string, init?: RequestInit) => {
      const route = `${init?.method ?? 'GET'} ${url.replace('/api/v1', '')}`
      const body = init?.body ? JSON.parse(init.body as string) : undefined
      requests.push({ route, body })

      const reply = replies[route]
      if (reply?.status === 204) return new Response(null, { status: 204 })
      if (reply) return Response.json(reply.body, { status: reply.status })
      if (route === 'GET /session') return Response.json({ login: false, user: null })
      if (route === 'GET /health') return Response.json({ status: 'ok', version: 'v1' })
      if (route === 'GET /clusters') return Response.json(clusters)
      if (route.endsWith('/status') || route === 'POST /clusters/test') {
        return Response.json({ clusterId: 'k', brokers: 1, warnings: [], schemaRegistry: false, connect: false })
      }
      if (route.endsWith('/overview')) return Response.json(overview())
      if (route.endsWith('/brokers')) return Response.json([broker({ controller: true })])
      if (route.includes('/topics?')) return Response.json(topicPage([topic()]))
      if (route.includes('/groups?')) return Response.json(groupPage([group()]))
      if (route.startsWith('GET') && route.endsWith('/alerts')) {
        return Response.json({ off: false, problem: '', rules: [], firing: [], past: [] })
      }
      if (route === 'GET /notifications') return Response.json({ host: '', format: '', problem: '' })
      if (route.includes('/lag?')) return Response.json({ days: 7, from: 0, to: 3_600_000, step: 60_000, points: [], topics: [] })
      if (/^GET .*\/groups\/[^/]+$/.test(route)) return Response.json(groupDetails())
      if (/^GET .*\/topics\/[^/]+$/.test(route)) return Response.json(topicDetails())
      if (route.endsWith('/configs')) return Response.json(configs)
      if (route === 'POST /clusters') {
        clusters.push(cluster({ id: 'new', name: body.name }))
        return Response.json(clusters.at(-1), { status: 201 })
      }
      const index = clusters.findIndex((c) => route.endsWith(`/clusters/${c.id}`))
      if (route.startsWith('PUT') && index >= 0) {
        clusters[index] = { ...clusters[index]!, name: body.name, color: body.color, readOnly: body.readOnly }
        return Response.json(clusters[index])
      }
      if (route.startsWith('DELETE') && index >= 0) {
        clusters.splice(index, 1)
        return new Response(null, { status: 204 })
      }
      throw new Error(`unexpected request: ${route}`)
    }),
  )
  return requests
}
