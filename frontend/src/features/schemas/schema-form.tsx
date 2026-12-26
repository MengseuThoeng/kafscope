import { useQuery } from '@tanstack/react-query'
import { Plus, Trash2 } from 'lucide-react'
import { useState, type ReactNode, type SubmitEvent } from 'react'
import { Link, useNavigate, useParams } from 'react-router'
import { EmptyState } from '@/components/page'
import { QueryError } from '@/components/query-error'
import { Button } from '@/components/ui/button'
import { Field, Input, Select, Textarea } from '@/components/ui/field'
import { useCanChange } from '@/features/auth/api'
import type { Cluster } from '@/features/clusters/api'
import { CurrentCluster } from '@/features/clusters/cluster-label'
import { ClusterPage } from '@/features/clusters/cluster-page'
import { clusterPath } from '@/features/clusters/current-cluster'
import { ApiError } from '@/lib/api'
import {
  levels,
  readable,
  schemaQuery,
  schemaTypes,
  useAddSchema,
  useCheckSchema,
  versionQuery,
  type NewSchema,
  type Reference,
  type SchemaCheck,
  type SchemaType,
  type SchemaVersion,
} from './api'
import { SchemaDiff } from './schema-diff'

export function NewSchemaPage() {
  return (
    <ClusterPage title="New schema" parent={{ label: 'Schemas', page: 'schemas' }}>
      {(cluster) => (
        <Allowed cluster={cluster}>
          <SchemaForm key={cluster.id} cluster={cluster} />
        </Allowed>
      )}
    </ClusterPage>
  )
}

export function NewVersionPage() {
  const { subject = '' } = useParams()
  return (
    <ClusterPage title={`Add version to ${subject}`} parent={{ label: 'Schemas', page: 'schemas' }}>
      {(cluster) => (
        <Allowed cluster={cluster}>
          <NewVersion key={`${cluster.id}/${subject}`} cluster={cluster} subject={subject} />
        </Allowed>
      )}
    </ClusterPage>
  )
}

function Allowed({ cluster, children }: { cluster: Cluster; children: ReactNode }) {
  const canChange = useCanChange(cluster)
  if (canChange && cluster.schemaRegistry.url) return children
  return (
    <EmptyState
      title="You can't change schemas here"
      action={
        <Button asChild>
          <Link to={clusterPath(cluster.id, 'schemas')}>All schemas</Link>
        </Button>
      }
    >
      {!cluster.schemaRegistry.url
        ? `${cluster.name} has no Schema Registry address.`
        : cluster.readOnly
          ? `${cluster.name} is read-only in Kafscope.`
          : 'Ask an admin to make you an editor of this cluster.'}
    </EmptyState>
  )
}

function NewVersion({ cluster, subject }: { cluster: Cluster; subject: string }) {
  const details = useQuery(schemaQuery(cluster.id, subject))
  const number = details.data?.versions.at(-1)
  const latest = useQuery({ ...versionQuery(cluster.id, subject, number ?? 0), enabled: number !== undefined })
  if (latest.data) return <SchemaForm cluster={cluster} latest={latest.data} />
  const failed = details.isError ? details : latest.isError ? latest : undefined
  if (failed) return <QueryError title="Can't read this schema" query={failed} />
  return (
    <p role="status" className="py-2 text-muted-foreground">
      Reading the schema
    </p>
  )
}

const examples: Record<SchemaType, string> = {
  avro: `{
  "type": "record",
  "name": "Order",
  "fields": [
    { "name": "id", "type": "string" }
  ]
}`,
  protobuf: `syntax = "proto3";

message Order {
  string id = 1;
}`,
  json: `{
  "type": "object",
  "properties": {
    "id": { "type": "string" }
  }
}`,
}

/** `latest` is the version to start from. Without it the schema is new. */
function SchemaForm({ cluster, latest: newest }: { cluster: Cluster; latest?: SchemaVersion }) {
  const navigate = useNavigate()
  // A version that someone else adds meanwhile must not replace what was typed.
  const [latest] = useState(newest)
  const [before] = useState(() => (latest ? readable(latest.type, latest.schema) : ''))
  const [subject, setSubject] = useState(latest?.subject ?? '')
  const [type, setType] = useState<SchemaType>(latest?.type ?? 'avro')
  const [text, setText] = useState(before)
  const [references, setReferences] = useState<Reference[]>(latest?.references ?? [])
  const check = useCheckSchema(cluster.id)
  const add = useAddSchema(cluster.id)

  const edited = () => {
    check.reset()
    add.reset()
  }
  const changeReference = (at: number, change: Partial<Reference>) => {
    edited()
    setReferences((list) => list.map((r, i) => (i === at ? { ...r, ...change } : r)))
  }
  const body: NewSchema = { type, schema: text, references }
  const run = async (onlyCheck: boolean) => {
    edited()
    try {
      if (onlyCheck || latest) {
        const result = await check.mutateAsync({ subject, body })
        if (onlyCheck || result.sameAs > 0 || result.conflicts.length > 0) return
      }
      await add.mutateAsync({ subject, body, isNew: !latest })
    } catch {
      return // shown from the mutation
    }
    void navigate(clusterPath(cluster.id, `schemas/${encodeURIComponent(subject)}`))
  }
  const submit = (e: SubmitEvent) => {
    e.preventDefault()
    if (!busy) void run(false)
  }

  const busy = check.isPending || add.isPending
  const error = add.error ?? check.error
  const errorField = error instanceof ApiError ? error.field : undefined
  const errorFor = (field: string) => (errorField === field ? error?.message : undefined)
  const shownByField = errorField === 'schema' || (!latest && errorField === 'subject')
  const changed = readable(type, text) !== before
  const back = latest ? `schemas/${encodeURIComponent(subject)}` : 'schemas'
  return (
    <form noValidate onSubmit={submit} className="max-w-4xl">
      <p className="mb-5 max-w-[70ch] leading-relaxed text-muted-foreground">
        {latest ? (
          <>
            This starts from version {latest.version}. The new version is added to the Schema Registry of <CurrentCluster />,
            and the earlier ones stay.
          </>
        ) : (
          <>
            Adds a schema to the Schema Registry of <CurrentCluster />, for producers and consumers to use.
          </>
        )}
      </p>

      {!latest && (
        <div className="mb-5 grid gap-4 sm:grid-cols-2">
          <Field
            label="Name"
            error={errorFor('subject')}
            hint="Mostly the topic with -value or -key at the end, such as orders-value. You can't change it later."
          >
            {(control) => (
              <Input
                {...control}
                autoComplete="off"
                spellCheck={false}
                className="font-mono text-[13px]"
                value={subject}
                onChange={(e) => {
                  edited()
                  setSubject(e.target.value)
                }}
              />
            )}
          </Field>
          <Field label="Type">
            {(control) => (
              <Select
                {...control}
                value={type}
                onChange={(e) => {
                  edited()
                  setType(e.target.value as SchemaType)
                }}
              >
                {Object.entries(schemaTypes).map(([value, label]) => (
                  <option key={value} value={value}>
                    {label}
                  </option>
                ))}
              </Select>
            )}
          </Field>
        </div>
      )}

      <Field label="Schema" error={errorFor('schema')}>
        {(control) => (
          <Textarea
            {...control}
            spellCheck={false}
            rows={Math.min(24, Math.max(12, text.split('\n').length + 1))}
            placeholder={examples[type]}
            className="font-mono text-[13px] leading-relaxed"
            value={text}
            onChange={(e) => {
              edited()
              setText(e.target.value)
            }}
          />
        )}
      </Field>

      <section className="mt-5">
        <h2 className="font-medium">References</h2>
        <p className="mt-0.5 text-xs text-muted-foreground">
          Other schemas in the registry that this one uses by name. Most schemas have none.
        </p>
        {references.map((r, i) => (
          <div key={i} className="mt-3 grid grid-cols-2 items-end gap-2 sm:grid-cols-[1fr_1fr_6rem_auto]">
            <Field label="Name in this schema">
              {(control) => (
                <Input
                  {...control}
                  spellCheck={false}
                  className="font-mono text-[13px]"
                  value={r.name}
                  onChange={(e) => changeReference(i, { name: e.target.value })}
                />
              )}
            </Field>
            <Field label="Schema in the registry">
              {(control) => (
                <Input
                  {...control}
                  spellCheck={false}
                  className="font-mono text-[13px]"
                  value={r.subject}
                  onChange={(e) => changeReference(i, { subject: e.target.value })}
                />
              )}
            </Field>
            <Field label="Version">
              {(control) => (
                <Input
                  {...control}
                  type="number"
                  min={1}
                  value={r.version || ''}
                  onChange={(e) => changeReference(i, { version: Math.trunc(Number(e.target.value)) })}
                />
              )}
            </Field>
            <Button
              variant="ghost"
              size="icon"
              aria-label={`Remove reference ${r.name || i + 1}`}
              onClick={() => {
                edited()
                setReferences((list) => list.filter((_, at) => at !== i))
              }}
            >
              <Trash2 />
            </Button>
          </div>
        ))}
        <Button
          variant="outline"
          className="mt-3"
          onClick={() => {
            edited()
            setReferences((list) => [...list, { name: '', subject: '', version: 1 }])
          }}
        >
          <Plus />
          Add reference
        </Button>
      </section>

      {latest && changed && (
        <section className="mt-6">
          <h2 className="mb-1 font-medium">What changes</h2>
          <SchemaDiff before={before} after={readable(type, text)} />
        </section>
      )}

      <div className="sticky bottom-0 mt-6 border-t bg-background py-3">
        <div className="flex flex-wrap items-center gap-2">
          <Button type="submit" disabled={busy}>
            {latest ? 'Add version' : 'Create schema'}
          </Button>
          <Button variant="outline" disabled={busy} onClick={() => void run(true)}>
            Check
          </Button>
          <Button asChild variant="ghost">
            <Link to={clusterPath(cluster.id, back)}>Cancel</Link>
          </Button>
          <p role="status" className="empty:hidden sm:pl-2">
            {busy && 'Waiting for the Schema Registry'}
          </p>
        </div>
        {check.data && !busy && <Result result={check.data} />}
        {error && (
          <p role="alert" className="mt-2 max-w-[80ch] break-words text-destructive">
            {shownByField ? 'Fix the problem above, then try again.' : error.message}
          </p>
        )}
      </div>
    </form>
  )
}

function Result({ result: { sameAs, level, compared, conflicts } }: { result: SchemaCheck }) {
  if (sameAs > 0) {
    return (
      <p role="status" className="mt-2">
        Version {sameAs} is the same schema already, so there is nothing to add.
      </p>
    )
  }
  const rule = level && levels[level]
  if (conflicts.length === 0) {
    return (
      <p role="status" className="mt-2 max-w-[80ch] leading-relaxed">
        {!rule
          ? 'Kafscope can read this schema. There is no earlier version to compare it with.'
          : compared.length === 0
            ? 'The schema is valid. The compatibility rule allows any change, so nothing was compared.'
            : `This fits ${compared.length === 1 ? `version ${compared[0]}` : `all ${compared.length} versions that were compared`}. The rule is “${rule.label}”.`}
      </p>
    )
  }
  return (
    <div role="alert" className="mt-2 max-h-48 max-w-[80ch] overflow-y-auto border-l-2 border-destructive pl-3 leading-relaxed">
      <p className="font-medium">This breaks the compatibility rule{rule && ` “${rule.label}”`}. Nothing was added.</p>
      {rule && <p className="text-muted-foreground">With this rule: {rule.hint}</p>}
      <ul className="mt-1 space-y-1">
        {conflicts.map(({ version, reasons }) => (
          <li key={version} className="break-words">
            Version {version}: {reasons.join('; ') || 'the registry gave no reason.'}
          </li>
        ))}
      </ul>
    </div>
  )
}
