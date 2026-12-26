import { useQuery } from '@tanstack/react-query'
import { useMemo, useState } from 'react'
import { Link, useNavigate, useParams, useSearchParams } from 'react-router'
import { Fact, Facts } from '@/components/facts'
import { CopyButton, JsonText } from '@/components/json-text'
import { QueryError } from '@/components/query-error'
import { Tab, Tabs } from '@/components/tabs'
import { Button } from '@/components/ui/button'
import { ConfirmDialog } from '@/components/ui/dialog'
import { Select } from '@/components/ui/field'
import { useCanChange } from '@/features/auth/api'
import type { Cluster } from '@/features/clusters/api'
import { CurrentCluster } from '@/features/clusters/cluster-label'
import { ClusterPage } from '@/features/clusters/cluster-page'
import { clusterPath } from '@/features/clusters/current-cluster'
import { plural } from '@/lib/format'
import { formatJson } from '@/lib/json'
import {
  levels,
  readable,
  schemaQuery,
  schemaTypes,
  useDeleteSchema,
  versionQuery,
  type SchemaDetails,
  type SchemaVersion,
} from './api'
import { CompatibilityDialog } from './compatibility-dialog'
import { SchemaDiff } from './schema-diff'
import { NoRegistry } from './schemas-page'

export function SchemaPage() {
  const { subject = '' } = useParams()
  return (
    <ClusterPage title={subject} parent={{ label: 'Schemas', page: 'schemas' }}>
      {(cluster) =>
        cluster.schemaRegistry.url ? (
          <SchemaView key={`${cluster.id}/${subject}`} cluster={cluster} subject={subject} />
        ) : (
          <NoRegistry cluster={cluster} />
        )
      }
    </ClusterPage>
  )
}

function SchemaView({ cluster, subject }: { cluster: Cluster; subject: string }) {
  const [params] = useSearchParams()
  const canChange = useCanChange(cluster)
  const [changingRule, setChangingRule] = useState(false)
  const [deleting, setDeleting] = useState<'all' | number>()
  const details = useQuery(schemaQuery(cluster.id, subject))
  const versions = details.data?.versions ?? []
  const latest = versions.at(-1)
  const number = (name: string) => versions.find((v) => `${v}` === params.get(name))
  const shown = number('version') ?? latest
  const version = useQuery({ ...versionQuery(cluster.id, subject, shown ?? 0), enabled: shown !== undefined })

  if (!details.data) {
    return details.isError ? (
      <QueryError
        title="Can't read this schema"
        query={details}
        actions={
          <Button asChild variant="outline">
            <Link to={clusterPath(cluster.id, 'schemas')}>All schemas</Link>
          </Button>
        }
      />
    ) : (
      <Reading />
    )
  }
  const { compatibility, topic } = details.data
  const comparing = params.get('tab') === 'compare' && versions.length > 1
  return (
    <>
      <div className="flex flex-wrap items-start justify-between gap-x-8 gap-y-4">
        <Facts>
          {version.data && <Fact label="Type">{schemaTypes[version.data.type]}</Fact>}
          <Fact label="Versions">{versions.length}</Fact>
          <Fact label="Compatibility rule">
            <span title={levels[compatibility.level]?.hint}>{levels[compatibility.level]?.label ?? 'Unknown'}</span>
            {!compatibility.own && <span className="text-muted-foreground">, the default</span>}
          </Fact>
          {topic && (
            <Fact label="Topic">
              <Link
                to={clusterPath(cluster.id, `topics/${encodeURIComponent(topic)}`)}
                className="font-mono text-[13px] break-all underline underline-offset-4"
              >
                {topic}
              </Link>
            </Fact>
          )}
        </Facts>
        {canChange && (
          <div className="flex flex-wrap gap-2">
            <Button asChild>
              <Link to={clusterPath(cluster.id, `schemas/${encodeURIComponent(subject)}/new-version`)}>Add version</Link>
            </Button>
            <Button variant="outline" onClick={() => setChangingRule(true)}>
              Change rule
            </Button>
            <Button variant="outline" onClick={() => setDeleting('all')}>
              Delete
            </Button>
          </div>
        )}
      </div>

      <div className="mt-6" />
      <Tabs label="Schema">
        <Tab to="?" label="Schema" active={!comparing} />
        {versions.length > 1 && <Tab to="?tab=compare" label="Compare versions" active={comparing} />}
      </Tabs>
      {comparing ? (
        <Compare
          cluster={cluster}
          subject={subject}
          versions={versions}
          from={number('from') ?? versions.at(-2)!}
          to={number('to') ?? latest!}
        />
      ) : version.data ? (
        <Version
          clusterId={cluster.id}
          version={version.data}
          versions={versions}
          onDelete={canChange && versions.length > 1 ? () => setDeleting(shown) : undefined}
        />
      ) : version.isError ? (
        <QueryError title="Can't read this version" query={version} />
      ) : (
        <Reading />
      )}

      {changingRule && (
        <CompatibilityDialog
          clusterId={cluster.id}
          subject={subject}
          level={compatibility.own ? compatibility.level : ''}
          onClose={() => setChangingRule(false)}
        />
      )}
      {deleting !== undefined && (
        <DeleteDialog clusterId={cluster.id} schema={details.data} version={deleting} onClose={() => setDeleting(undefined)} />
      )}
    </>
  )
}

const Reading = () => (
  <p role="status" className="py-2 text-muted-foreground">
    Reading the schema
  </p>
)

interface VersionProps {
  clusterId: string
  version: SchemaVersion
  versions: number[]
  /** Left out where this version can't be deleted by itself. */
  onDelete?: () => void
}

function Version({ clusterId, version: v, versions, onDelete }: VersionProps) {
  const [, setParams] = useSearchParams()
  const json = useMemo(() => (v.type === 'protobuf' ? null : formatJson(v.schema)), [v])
  const latest = versions.at(-1)
  return (
    <>
      <div className="mb-2 flex flex-wrap items-center gap-x-4 gap-y-2">
        <Select
          aria-label="Version"
          className="w-auto"
          value={v.version}
          onChange={(e) =>
            setParams(Number(e.target.value) === latest ? {} : { version: e.target.value }, { replace: true })
          }
        >
          {versions.toReversed().map((n) => (
            <option key={n} value={n}>
              Version {n}
              {n === latest && ', latest'}
            </option>
          ))}
        </Select>
        <span className="text-xs text-muted-foreground tabular-nums">Schema ID {v.schemaId}</span>
        <div className="ml-auto flex items-center">
          {onDelete && (
            <Button variant="ghost" onClick={onDelete}>
              Delete this version
            </Button>
          )}
          <CopyButton label="Schema" text={readable(v.type, v.schema)} />
        </div>
      </div>
      <pre className="rounded-md border bg-background p-3 font-mono text-[13px] leading-relaxed break-words whitespace-pre-wrap">
        {json ? <JsonText tokens={json} /> : v.schema}
      </pre>
      {v.references.length > 0 && (
        <section className="mt-6">
          <h2 className="mb-2 font-medium">Schemas it uses</h2>
          <ul className="space-y-1">
            {v.references.map((r) => (
              <li key={r.name}>
                <span className="font-mono text-[13px] break-all">{r.name}</span>
                <span className="text-muted-foreground"> from </span>
                <Link
                  to={clusterPath(clusterId, `schemas/${encodeURIComponent(r.subject)}?version=${r.version}`)}
                  className="font-mono text-[13px] break-all underline underline-offset-4"
                >
                  {r.subject}
                </Link>
                <span className="text-muted-foreground">, version {r.version}</span>
              </li>
            ))}
          </ul>
        </section>
      )}
    </>
  )
}

interface CompareProps {
  cluster: Cluster
  subject: string
  versions: number[]
  from: number
  to: number
}

function Compare({ cluster, subject, versions, from, to }: CompareProps) {
  const [, setParams] = useSearchParams()
  const before = useQuery(versionQuery(cluster.id, subject, from))
  const after = useQuery(versionQuery(cluster.id, subject, to))
  const failed = before.isError ? before : after.isError ? after : undefined
  const pick = (change: { from?: string; to?: string }) =>
    setParams({ tab: 'compare', from: `${from}`, to: `${to}`, ...change }, { replace: true })
  const options = versions.toReversed().map((n) => (
    <option key={n} value={n}>
      Version {n}
    </option>
  ))
  return (
    <>
      <div className="mb-4 flex flex-wrap items-center gap-2">
        <span className="text-muted-foreground">From</span>
        <Select aria-label="From version" className="w-auto" value={from} onChange={(e) => pick({ from: e.target.value })}>
          {options}
        </Select>
        <span className="text-muted-foreground">to</span>
        <Select aria-label="To version" className="w-auto" value={to} onChange={(e) => pick({ to: e.target.value })}>
          {options}
        </Select>
      </div>
      {failed ? (
        <QueryError title="Can't read this version" query={failed} />
      ) : before.data && after.data ? (
        <SchemaDiff
          before={readable(before.data.type, before.data.schema)}
          after={readable(after.data.type, after.data.schema)}
        />
      ) : (
        <Reading />
      )}
    </>
  )
}

interface DeleteProps {
  clusterId: string
  schema: SchemaDetails
  version: 'all' | number
  onClose: () => void
}

function DeleteDialog({ clusterId, schema, version, onClose }: DeleteProps) {
  const [, setParams] = useSearchParams()
  const navigate = useNavigate()
  const remove = useDeleteSchema(clusterId, schema.subject)
  const all = version === 'all'
  return (
    <ConfirmDialog
      title={all ? 'Delete this schema?' : `Delete version ${version}?`}
      description={
        <>
          This deletes {all ? plural(schema.versions.length, 'version') : `version ${version} of this schema`} from the Schema
          Registry of <CurrentCluster />. Messages stay readable, because the registry still knows the schema by its ID.
          Applications that look it up by its name no longer find it.
        </>
      }
      typeToConfirm={schema.subject}
      action={all ? 'Delete schema' : 'Delete version'}
      pending={remove.isPending}
      error={remove.error?.message}
      onConfirm={(confirm) =>
        remove.mutate(
          { version: all ? undefined : version, confirm },
          {
            onSuccess: () => {
              if (all) void navigate(clusterPath(clusterId, 'schemas'))
              else {
                setParams({}, { replace: true })
                onClose()
              }
            },
          },
        )
      }
      onClose={onClose}
    />
  )
}
