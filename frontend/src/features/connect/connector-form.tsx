import { useQuery } from '@tanstack/react-query'
import { ClipboardPaste, Plus } from 'lucide-react'
import { useEffect, useId, useRef, useState, type ReactNode, type SubmitEvent } from 'react'
import { Link, useNavigate, useParams } from 'react-router'
import { EmptyState } from '@/components/page'
import { QueryError } from '@/components/query-error'
import { Button } from '@/components/ui/button'
import { Field, Input, Select } from '@/components/ui/field'
import { useCanChange } from '@/features/auth/api'
import type { Cluster } from '@/features/clusters/api'
import { CurrentCluster } from '@/features/clusters/cluster-label'
import { ClusterPage } from '@/features/clusters/cluster-page'
import { clusterPath } from '@/features/clusters/current-cluster'
import { ApiError } from '@/lib/api'
import { plural } from '@/lib/format'
import {
  connectorQuery,
  definitionsQuery,
  pluginsQuery,
  useSaveConnector,
  type ConnectorDetails,
  type NewSetting,
  type SettingProblem,
} from './api'
import { shortClass } from './connector-state'
import { direction } from './connectors-page'
import { PasteJsonDialog, type Pasted } from './paste-json'
import { SettingField } from './setting-field'

export function NewConnectorPage() {
  return (
    <ClusterPage title="New connector" parent={{ label: 'Connect', page: 'connect' }}>
      {(cluster) => (
        <Allowed cluster={cluster}>
          <ConnectorForm key={cluster.id} cluster={cluster} />
        </Allowed>
      )}
    </ClusterPage>
  )
}

export function EditConnectorPage() {
  const { connect = '', name = '' } = useParams()
  return (
    <ClusterPage title={`Edit ${name}`} parent={{ label: 'Connect', page: 'connect' }}>
      {(cluster) => (
        <Allowed cluster={cluster}>
          <EditConnector key={`${cluster.id}/${connect}/${name}`} cluster={cluster} connect={connect} name={name} />
        </Allowed>
      )}
    </ClusterPage>
  )
}

function Allowed({ cluster, children }: { cluster: Cluster; children: ReactNode }) {
  const canChange = useCanChange(cluster)
  if (canChange && cluster.connect.length > 0) return children
  return (
    <EmptyState
      title="You can't change connectors here"
      action={
        <Button asChild>
          <Link to={clusterPath(cluster.id, 'connect')}>All connectors</Link>
        </Button>
      }
    >
      {cluster.connect.length === 0
        ? `${cluster.name} has no Kafka Connect address.`
        : cluster.readOnly
          ? `${cluster.name} is read-only in Kafscope.`
          : 'Ask an admin to make you an editor of this cluster.'}
    </EmptyState>
  )
}

function EditConnector({ cluster, connect, name }: { cluster: Cluster; connect: string; name: string }) {
  // Settings that change while someone edits them must not replace what they typed.
  const connector = useQuery({ ...connectorQuery(cluster.id, connect, name), refetchInterval: false, refetchOnWindowFocus: false })
  if (connector.data) return <ConnectorForm cluster={cluster} existing={connector.data} />
  if (connector.isError) return <QueryError title="Can't read this connector" query={connector} />
  return (
    <p role="status" className="py-2 text-muted-foreground">
      Reading the connector
    </p>
  )
}

const without = (list: string[], name: string) => list.filter((n) => n !== name)

function ConnectorForm({ cluster, existing: latest }: { cluster: Cluster; existing?: ConnectorDetails }) {
  const navigate = useNavigate()
  const [existing] = useState(latest)
  const [saved] = useState(
    () => new Map(existing?.config.filter((s) => s.name !== 'name' && s.name !== 'connector.class').map((s) => [s.name, s])),
  )
  const [connect, setConnect] = useState(existing?.connect ?? cluster.connect[0]!.name)
  const [name, setName] = useState(existing?.name ?? '')
  const [className, setClassName] = useState(existing?.class ?? '')
  const [values, setValues] = useState<Record<string, string>>(() =>
    Object.fromEntries([...saved.values()].map((s) => [s.name, s.value])),
  )
  const [added, setAdded] = useState<string[]>(() => [...saved.keys()])
  const [removed, setRemoved] = useState<string[]>([])
  const [problems, setProblems] = useState<SettingProblem[]>([])
  const [newest, setNewest] = useState('')
  const [attempts, setAttempts] = useState(0)
  const [pasting, setPasting] = useState(false)
  const formRef = useRef<HTMLFormElement>(null)

  const plugins = useQuery({ ...pluginsQuery(cluster.id, connect), enabled: !existing })
  const definitions = useQuery({ ...definitionsQuery(cluster.id, connect, className), enabled: !!className })
  const save = useSaveConnector(cluster.id, !!existing)

  const known = new Map(definitions.data?.map((d) => [d.name, d]))
  // A new connector starts with what it needs and what most people set.
  const starters = existing
    ? []
    : (definitions.data ?? [])
        .filter((d) => d.required || (d.importance === 'HIGH' && d.default === null))
        .sort((a, b) => Number(b.required) - Number(a.required))
        .map((d) => d.name)
  const names = [...new Set([...starters, ...added])].filter((n) => !removed.includes(n))

  // An error in a setting is about the connector as it was.
  const edited = () => {
    save.reset()
    setProblems([])
  }
  const set = (setting: string, value: string) => {
    setValues((v) => ({ ...v, [setting]: value }))
    save.reset()
    setProblems((p) => p.filter((x) => x.setting !== setting))
  }
  const show = (settings: string[]) => {
    setAdded((a) => [...new Set([...a, ...settings])])
    setRemoved((r) => r.filter((n) => !settings.includes(n)))
  }
  const remove = (setting: string) => {
    edited()
    setAdded((a) => without(a, setting))
    setRemoved((r) => [...without(r, setting), setting])
    setValues((v) => Object.fromEntries(Object.entries(v).filter(([n]) => n !== setting)))
  }
  const paste = ({ name: pastedName, config: { 'connector.class': pastedClass, ...config } }: Pasted) => {
    if (existing && pastedClass && pastedClass !== className) {
      throw new Error(`This is for another class. This connector is a ${shortClass(className)}.`)
    }
    edited()
    if (!existing) {
      if (pastedName) setName(pastedName)
      if (pastedClass) setClassName(pastedClass)
    }
    setValues((v) => ({ ...v, ...config }))
    show(Object.keys(config))
    setPasting(false)
  }

  const settings = (): NewSetting[] => [
    existing ? { name: 'connector.class', keep: true } : { name: 'connector.class', value: className },
    ...names.flatMap((n): NewSetting[] => {
      const before = saved.get(n)
      const value = values[n] ?? ''
      if (before && value === before.value) return [{ name: n, keep: true }]
      return value || before ? [{ name: n, value }] : []
    }),
  ]

  const run = (onlyCheck: boolean) => {
    setProblems([])
    save.mutate(
      { connect, name, settings: settings(), onlyCheck },
      {
        onSettled: () => setAttempts((n) => n + 1),
        onSuccess: (found) => {
          // Some problems are reported for two settings, of which one is enough.
          const shown = found.filter(
            (p) => names.includes(p.setting) || !found.some((o) => o !== p && names.includes(o.setting) && o.message === p.message),
          )
          setProblems(shown)
          show(shown.map((p) => p.setting).filter((n) => n && n !== 'name' && n !== 'connector.class'))
          if (!onlyCheck && found.length === 0) {
            void navigate(clusterPath(cluster.id, `connect/${encodeURIComponent(connect)}/${encodeURIComponent(name)}`))
          }
        },
      },
    )
  }
  const submit = (e: SubmitEvent) => {
    e.preventDefault()
    if (!save.isPending) run(false)
  }

  const error = save.error
  const errorField = error instanceof ApiError ? error.field : undefined
  const errorFor = (field: string) =>
    problems.find((p) => p.setting === field)?.message ?? (errorField === field ? error?.message : undefined)
  const general = problems.filter((p) => !p.setting)
  const shownByField = !!errorField && ['name', 'connector.class', ...names].includes(errorField)
  // Only after a check: while someone types, the cursor has to stay.
  useEffect(() => {
    if (attempts > 0) formRef.current?.querySelector<HTMLElement>('[aria-invalid]')?.focus()
  }, [attempts])

  const back = existing
    ? `connect/${encodeURIComponent(connect)}/${encodeURIComponent(name)}?tab=settings`
    : 'connect'
  const addable = (definitions.data ?? []).filter((d) => !names.includes(d.name))
  const chosen = plugins.data?.find((p) => p.class === className)
  return (
    <>
      <form ref={formRef} noValidate onSubmit={submit} className="max-w-4xl">
        <p className="mb-5 max-w-[70ch] leading-relaxed text-muted-foreground">
          {existing ? (
            <>
              Saving restarts this <span className="text-foreground">{shortClass(className)}</span> on <CurrentCluster /> with the
              new settings. It continues where it was.
            </>
          ) : (
            <>
              A connector copies data between <CurrentCluster /> and another system, such as a database. It starts as soon as you
              create it.
            </>
          )}
        </p>

        {!existing && (
          <div className="mb-6 grid gap-4 sm:grid-cols-2">
            {cluster.connect.length > 1 && (
              <Field label="Connect cluster">
                {(control) => (
                  <Select
                    {...control}
                    value={connect}
                    onChange={(e) => {
                      edited()
                      setConnect(e.target.value)
                    }}
                  >
                    {cluster.connect.map((c) => (
                      <option key={c.name}>{c.name}</option>
                    ))}
                  </Select>
                )}
              </Field>
            )}
            <Field
              label="Class"
              error={plugins.error?.message ?? errorFor('connector.class')}
              hint={
                chosen ? (
                  <>
                    <span className="font-mono break-all">{chosen.class}</span>, version {chosen.version}
                  </>
                ) : (
                  'What this Kafka Connect cluster has installed.'
                )
              }
            >
              {(control) => (
                <Select
                  {...control}
                  value={className}
                  onChange={(e) => {
                    edited()
                    setClassName(e.target.value)
                    setAdded([])
                    setRemoved([])
                  }}
                >
                  <option value="">{plugins.isPending ? 'Reading classes' : 'Choose a class'}</option>
                  {className && !chosen && <option value={className}>{shortClass(className)}</option>}
                  {(['source', 'sink'] as const).map((type) => (
                    <optgroup key={type} label={direction[type]}>
                      {plugins.data
                        ?.filter((p) => p.type === type)
                        .map((p) => (
                          <option key={p.class} value={p.class}>
                            {shortClass(p.class)}
                          </option>
                        ))}
                    </optgroup>
                  ))}
                </Select>
              )}
            </Field>
            <Field label="Name" error={errorFor('name')} hint="You can't change it later.">
              {(control) => (
                <Input
                  {...control}
                  autoComplete="off"
                  spellCheck={false}
                  className="font-mono text-[13px]"
                  value={name}
                  onChange={(e) => {
                    edited()
                    setName(e.target.value)
                  }}
                />
              )}
            </Field>
          </div>
        )}

        <div className="flex flex-wrap items-end justify-between gap-3 border-b pb-3">
          <h2 className="font-medium">Settings</h2>
          <Button variant="outline" onClick={() => setPasting(true)}>
            <ClipboardPaste />
            Paste JSON
          </Button>
        </div>
        {!className ? (
          <p className="py-4 text-muted-foreground">Choose a class to see its settings, or paste the JSON of a connector.</p>
        ) : (
          <>
            {definitions.isPending && (
              <p role="status" className="border-b py-4 text-muted-foreground">
                Reading the settings of this class
              </p>
            )}
            {definitions.isError && (
              <p className="my-4 max-w-[80ch] border-l-2 border-ring pl-3 leading-relaxed">
                Kafscope can't describe the settings of this class. {definitions.error.message}
              </p>
            )}
            {names.map((n) => (
              <SettingField
                key={n}
                name={n}
                value={values[n] ?? ''}
                definition={known.get(n)}
                saved={saved.get(n)}
                error={errorFor(n)}
                autoFocus={n === newest}
                onChange={(v) => set(n, v)}
                onRemove={() => remove(n)}
              />
            ))}
            <AddSetting
              suggestions={addable}
              onAdd={(n) => {
                edited()
                show([n])
                setNewest(n)
              }}
            />
          </>
        )}

        <div className="sticky bottom-0 flex flex-wrap items-center gap-2 border-t bg-background py-3">
          <Button type="submit" disabled={save.isPending || !className}>
            {existing ? 'Save and restart' : 'Create connector'}
          </Button>
          <Button variant="outline" disabled={save.isPending || !className} onClick={() => run(true)}>
            Check settings
          </Button>
          <Button asChild variant="ghost">
            <Link to={clusterPath(cluster.id, back)}>Cancel</Link>
          </Button>
          <p role="status" className="basis-full leading-relaxed empty:hidden sm:basis-auto sm:pl-2">
            {save.isPending
              ? 'Waiting for Kafka Connect'
              : save.isSuccess && problems.length === 0 && 'Kafka Connect found no problems.'}
          </p>
          {(problems.length > 0 || error) && (
            <p role="alert" className="max-w-[80ch] basis-full break-words text-destructive">
              {general.length > 0
                ? general.map((p) => p.message).join(' ')
                : error && !shownByField
                  ? error.message
                  : `Fix ${plural(problems.length || 1, 'setting')} above, then try again.`}
            </p>
          )}
        </div>
      </form>
      {pasting && <PasteJsonDialog onPaste={paste} onClose={() => setPasting(false)} />}
    </>
  )
}

function AddSetting({ suggestions, onAdd }: { suggestions: { name: string; label: string }[]; onAdd: (name: string) => void }) {
  const [name, setName] = useState('')
  const id = useId()
  const add = () => {
    if (!name.trim()) return
    onAdd(name.trim())
    setName('')
  }
  return (
    <div className="flex max-w-xl items-end gap-2 py-4">
      <div className="grow">
        <Field label="Add a setting">
          {(control) => (
            <Input
              {...control}
              list={`${id}-names`}
              autoComplete="off"
              spellCheck={false}
              placeholder="Type to search, or any name"
              className="font-mono text-[13px]"
              value={name}
              onChange={(e) => setName(e.target.value)}
              onKeyDown={(e) => {
                if (e.key !== 'Enter') return
                // It is inside the form of the connector.
                e.preventDefault()
                add()
              }}
            />
          )}
        </Field>
      </div>
      <datalist id={`${id}-names`}>
        {suggestions.map((d) => (
          <option key={d.name} value={d.name}>
            {d.label}
          </option>
        ))}
      </datalist>
      <Button variant="outline" disabled={!name.trim()} onClick={add}>
        <Plus />
        Add
      </Button>
    </div>
  )
}
