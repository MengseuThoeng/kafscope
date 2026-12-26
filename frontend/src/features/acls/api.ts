import { keepPreviousData, queryOptions, useMutation, useQueryClient } from '@tanstack/react-query'
import { api } from '@/lib/api'

/** The names are those of Kafka. Newer ones than Kafscope knows are UNKNOWN. */
export interface Rule {
  /** Such as `User:orders-app`. `User:*` is everyone. */
  principal: string
  allow: boolean
  resource: string
  name: string
  /** LITERAL for the whole name, PREFIXED for its start. */
  pattern: string
  /** An IP address, or `*`. */
  host: string
  operations: string[]
}

export interface RulePage {
  /** The cluster does not check permissions at all. */
  off: boolean
  rules: Rule[]
  total: number
  page: number
  pageSize: number
}

export interface RuleCheck {
  total: number
  /** How many of them exist now. */
  existing: number
  warnings: string[]
}

/** What Kafscope can add, with the operations that Kafka uses on each. */
export const resources = {
  TOPIC: {
    label: 'Topic',
    operations: ['ALL', 'READ', 'WRITE', 'CREATE', 'DELETE', 'ALTER', 'DESCRIBE', 'DESCRIBE_CONFIGS', 'ALTER_CONFIGS'],
  },
  GROUP: { label: 'Consumer group', operations: ['ALL', 'READ', 'DELETE', 'DESCRIBE', 'DESCRIBE_CONFIGS', 'ALTER_CONFIGS'] },
  TRANSACTIONAL_ID: { label: 'Transactional ID', operations: ['ALL', 'WRITE', 'DESCRIBE'] },
  CLUSTER: {
    label: 'Cluster',
    operations: ['ALL', 'CREATE', 'ALTER', 'DESCRIBE', 'CLUSTER_ACTION', 'DESCRIBE_CONFIGS', 'ALTER_CONFIGS', 'IDEMPOTENT_WRITE'],
  },
}
export type Resource = keyof typeof resources

const words = (name: string) => name.charAt(0) + name.slice(1).toLowerCase().replaceAll('_', ' ')

export const resourceLabel = (resource: string) => resources[resource as Resource]?.label ?? words(resource)
export const operationLabel = (operation: string) => (operation === 'ALL' ? 'Everything' : words(operation))
/** Without `User:`, which almost all have. */
export const userName = (principal: string) => (principal === 'User:*' ? 'Everyone' : principal.replace(/^User:/, ''))

export interface RulesQuery {
  search?: string
  resource?: string
  /** Keeps what counts for this one resource, also rules for all or for the start of its name. */
  name?: string
  sort?: string
  page?: number
  pageSize?: number
}

const path = (cluster: string) => `/clusters/${encodeURIComponent(cluster)}/acls`

export const rulesQuery = (cluster: string, q: RulesQuery) => {
  const params = new URLSearchParams()
  for (const [name, value] of Object.entries(q)) if (value) params.set(name, `${value}`)
  return queryOptions({
    queryKey: ['cluster', cluster, 'acls', `${params}`],
    queryFn: ({ signal }) => api<RulePage>(`${path(cluster)}?${params}`, { signal }),
    placeholderData: keepPreviousData,
    retry: false,
  })
}

/** What removing the rule would do. */
export const removalQuery = (cluster: string, rule: Rule) =>
  queryOptions({
    queryKey: ['cluster', cluster, 'acl-removal', rule],
    queryFn: ({ signal }) =>
      api<RuleCheck>(`${path(cluster)}/check`, { method: 'POST', body: { rules: [rule], remove: true }, signal }),
    enabled: rule.operations.length > 0,
    placeholderData: keepPreviousData,
    gcTime: 0,
    retry: false,
  })

export const useCheckRules = (cluster: string) =>
  useMutation({
    mutationFn: (rules: Rule[]) =>
      api<RuleCheck>(`${path(cluster)}/check`, { method: 'POST', body: { rules, remove: false } }),
  })

export function useChangeRules(cluster: string, method: 'POST' | 'DELETE') {
  const client = useQueryClient()
  return useMutation({
    mutationFn: (rules: Rule[]) => api<void>(path(cluster), { method, body: { rules } }),
    onSuccess: () => client.invalidateQueries({ queryKey: ['cluster', cluster, 'acls'] }),
  })
}
