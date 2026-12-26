import { keepPreviousData, queryOptions, useMutation, useQueryClient } from '@tanstack/react-query'
import { api } from '@/lib/api'
import { formatJson } from '@/lib/json'

export type SchemaType = 'avro' | 'protobuf' | 'json'

export const schemaTypes: Record<SchemaType, string> = { avro: 'Avro', protobuf: 'Protobuf', json: 'JSON Schema' }

/** Another schema that one uses by name. */
export interface Reference {
  name: string
  subject: string
  version: number
}

/** In a list this is the latest version. */
export interface SchemaItem {
  subject: string
  type: SchemaType
  version: number
  schemaId: number
}

export interface SchemaVersion extends SchemaItem {
  schema: string
  references: Reference[]
}

export type Level =
  | 'NONE'
  | 'BACKWARD'
  | 'BACKWARD_TRANSITIVE'
  | 'FORWARD'
  | 'FORWARD_TRANSITIVE'
  | 'FULL'
  | 'FULL_TRANSITIVE'

export const levels: Record<Level, { label: string; hint: string }> = {
  BACKWARD: {
    label: 'Backward',
    hint: 'The new version can read messages of the latest one. Update consumers first, then producers.',
  },
  BACKWARD_TRANSITIVE: {
    label: 'Backward, all versions',
    hint: 'The new version can read messages of all earlier ones. Update consumers first, then producers.',
  },
  FORWARD: {
    label: 'Forward',
    hint: 'The latest version can read messages of the new one. Update producers first, then consumers.',
  },
  FORWARD_TRANSITIVE: {
    label: 'Forward, all versions',
    hint: 'All earlier versions can read messages of the new one. Update producers first, then consumers.',
  },
  FULL: {
    label: 'Full',
    hint: 'The new and the latest version can read messages of each other. Update in any order.',
  },
  FULL_TRANSITIVE: {
    label: 'Full, all versions',
    hint: 'The new and all earlier versions can read messages of each other. Update in any order.',
  },
  NONE: { label: 'No check', hint: 'Any change is allowed, so a new version can break consumers.' },
}

export interface SchemaPage {
  schemas: SchemaItem[]
  total: number
  page: number
  pageSize: number
  /** The default rule, or empty if it can't be read. */
  compatibility: Level | ''
}

export interface SchemaDetails {
  subject: string
  /** Oldest first. */
  versions: number[]
  /** `own` is false if it follows the default. */
  compatibility: { level: Level; own: boolean }
  /** The topic that uses it, by its name. Empty if there is none. */
  topic: string
}

export interface NewSchema {
  type: SchemaType
  schema: string
  references: Reference[]
}

export interface SchemaCheck {
  /** The version that has this schema already, or 0. */
  sameAs: number
  /** Empty if the schema is new. */
  level: Level | ''
  compared: number[]
  conflicts: { version: number; reasons: string[] }[]
}

export interface SchemasQuery {
  search?: string
  sort?: string
  page?: number
  pageSize?: number
}

const base = (cluster: string) => `/clusters/${encodeURIComponent(cluster)}`
const subjectPath = (cluster: string, subject: string) => `${base(cluster)}/schemas/${encodeURIComponent(subject)}`

export const schemasQuery = (cluster: string, q: SchemasQuery) => {
  const params = new URLSearchParams()
  for (const [name, value] of Object.entries(q)) if (value) params.set(name, `${value}`)
  return queryOptions({
    queryKey: ['cluster', cluster, 'schemas', `${params}`],
    queryFn: ({ signal }) => api<SchemaPage>(`${base(cluster)}/schemas?${params}`, { signal }),
    placeholderData: keepPreviousData,
    retry: false,
  })
}

export const schemaQuery = (cluster: string, subject: string) =>
  queryOptions({
    queryKey: ['cluster', cluster, 'schema', subject],
    queryFn: ({ signal }) => api<SchemaDetails>(subjectPath(cluster, subject), { signal }),
    retry: false,
  })

export const versionQuery = (cluster: string, subject: string, version: number) =>
  queryOptions({
    queryKey: ['cluster', cluster, 'schema-version', subject, version],
    queryFn: ({ signal }) => api<SchemaVersion>(`${subjectPath(cluster, subject)}/versions/${version}`, { signal }),
    // A version never changes.
    staleTime: Infinity,
    retry: false,
  })

function useChange<V, R>(cluster: string, change: (value: V) => Promise<R>) {
  const client = useQueryClient()
  return useMutation({
    mutationFn: change,
    onSuccess: () => {
      void client.invalidateQueries({ queryKey: ['cluster', cluster, 'schemas'] })
      // Not waited for: after a deletion this may be the page of a schema that is gone.
      void client.invalidateQueries({ queryKey: ['cluster', cluster, 'schema'] })
    },
  })
}

export const useCheckSchema = (cluster: string) =>
  useMutation({
    mutationFn: ({ subject, body }: { subject: string; body: NewSchema }) =>
      api<SchemaCheck>(`${subjectPath(cluster, subject)}/check`, { method: 'POST', body }),
  })

export const useAddSchema = (cluster: string) =>
  useChange(cluster, ({ subject, body, isNew }: { subject: string; body: NewSchema; isNew: boolean }) =>
    api<SchemaVersion>(`${subjectPath(cluster, subject)}/versions`, { method: 'POST', body: { ...body, new: isNew } }),
  )

/** Without a subject this changes the default. An empty level follows it again. */
export const useSetCompatibility = (cluster: string, subject?: string) =>
  useChange(cluster, (level: Level | '') =>
    api<SchemaDetails['compatibility']>(
      subject === undefined ? `${base(cluster)}/schema-compatibility` : `${subjectPath(cluster, subject)}/compatibility`,
      { method: 'PUT', body: { level } },
    ),
  )

/** Without a version this deletes all of them. */
export const useDeleteSchema = (cluster: string, subject: string) =>
  useChange(cluster, ({ version, confirm }: { version?: number; confirm: string }) =>
    api<void>(`${subjectPath(cluster, subject)}${version ? `/versions/${version}` : ''}`, {
      method: 'DELETE',
      body: { confirm },
    }),
  )

/** Avro and JSON Schema are JSON, which registries store on one line. */
export function readable(type: SchemaType, text: string) {
  const json = type === 'protobuf' ? null : formatJson(text)
  return json ? json.map((t) => t.text).join('') : text
}
