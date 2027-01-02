import { jsonFields } from '@/lib/json'
import type { Data } from './api'

const kinds = { c: 'insert', r: 'snapshot', u: 'update', d: 'delete', t: 'truncate' } as const

/** A row's fields, with their values as JSON. */
type Row = Map<string, string>

/** A change of a database row, as Debezium sends it. */
export interface Change {
  kind: (typeof kinds)[keyof typeof kinds]
  /** With its schema or database, such as `public.customers`. Empty if unknown. */
  table: string
  /** The name of the connector, such as `postgresql`. */
  database: string
  /** Null if there was no row, or if the database did not send it. */
  before: Row | null
  after: Row | null
}

// Debezium sends this for a long value that did not change and that PostgreSQL left out.
const notSent = '"__debezium_unavailable_value"'
export const isNotSent = (value: string | undefined) => value === notSent

// Most messages are something else, and a page can have 1,000 of them.
const looksLikeChange = /"op"\s*:\s*"[crudt]"/

/** Reads a change event, with or without its schema around it. Returns null for any other message. */
export function readChange(data: Data | null): Change | null {
  const text = data?.decoded?.text ?? data?.text
  if (!text || !looksLikeChange.test(text)) return null
  const outer = jsonFields(text)
  const event = outer?.has('schema') && outer.has('payload') ? jsonFields(outer.get('payload')!) : outer
  const source = jsonFields(event?.get('source') ?? '')
  const kind = kinds[word(event?.get('op')) as keyof typeof kinds]
  const database = word(source?.get('connector'))
  if (!event || !source || !kind || !database) return null

  const before = row(event.get('before'))
  const after = row(event.get('after'))
  // Without the row there is nothing to show that the message itself does not.
  if (kind !== 'truncate' && !(kind === 'delete' ? before : after)) return null
  const table = [word(source.get('schema')) || word(source.get('db')), word(source.get('table')) || word(source.get('collection'))]
  return { kind, database, before, after, table: table.filter(Boolean).join('.') }
}

/** The text of a JSON string, or nothing for other values. */
function word(json = 'null'): string {
  const value: unknown = JSON.parse(json)
  return typeof value === 'string' ? value : ''
}

/** MongoDB documents are JSON inside a string. */
const row = (json = 'null'): Row | null => jsonFields(json) ?? jsonFields(word(json))

export interface ChangedField {
  name: string
  /** Undefined if the field was not there. */
  before?: string
  after?: string
  changed: boolean
}

/** Every field of the row, in the order of the table. */
export function changedFields({ before, after }: Change): ChangedField[] {
  const names = new Set([...(after?.keys() ?? []), ...(before?.keys() ?? [])])
  return [...names].map((name) => {
    const [a, b] = [before?.get(name), after?.get(name)]
    return { name, before: a, after: b, changed: !!before && !!after && a !== b && !isNotSent(a) && !isNotSent(b) }
  })
}
