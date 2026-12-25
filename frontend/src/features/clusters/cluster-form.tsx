import { useQuery } from '@tanstack/react-query'
import { useEffect, useRef, useState } from 'react'
import { useNavigate, useParams } from 'react-router'
import { Button } from '@/components/ui/button'
import { FormDialog } from '@/components/ui/dialog'
import { Checkbox, Field, Input, Select, Textarea } from '@/components/ui/field'
import { useCan } from '@/features/auth/api'
import { ApiError } from '@/lib/api'
import { plural } from '@/lib/format'
import {
  clustersQuery,
  useSaveCluster,
  useTestCluster,
  type Cluster,
  type ClusterRequest,
  type ClusterColor,
  type Mechanism,
} from './api'
import { clusterColors, ClusterMark } from './cluster-label'
import { ConnectFields, type ConnectRow } from './connect-fields'
import { clusterPath } from './current-cluster'

interface FormState {
  name: string
  servers: string
  readOnly: boolean
  color: ClusterColor | ''
  tls: boolean
  skipVerify: boolean
  caCert: string
  clientCert: string
  clientKey: string
  mechanism: Mechanism
  username: string
  password: string
  registry: string
  registryUsername: string
  registryPassword: string
  connect: ConnectRow[]
}

const initialState = (c?: Cluster): FormState => ({
  name: c?.name ?? '',
  servers: c?.bootstrapServers.join(', ') ?? '',
  readOnly: c?.readOnly ?? false,
  color: c?.color ?? '',
  tls: c?.tls.enabled ?? false,
  skipVerify: c?.tls.skipVerify ?? false,
  caCert: c?.tls.caCert ?? '',
  clientCert: c?.tls.clientCert ?? '',
  clientKey: '',
  mechanism: c?.sasl.mechanism ?? '',
  username: c?.sasl.username ?? '',
  password: '',
  registry: c?.schemaRegistry.url ?? '',
  registryUsername: c?.schemaRegistry.username ?? '',
  registryPassword: '',
  connect: (c?.connect ?? []).map(({ hasPassword, ...k }, key) => ({ ...k, key, password: '', savedFor: hasPassword ? k.url : '' })),
})

/** An empty secret means "keep it" when one is saved. */
const secret = (value: string, saved: boolean | undefined) => (value === '' && saved ? undefined : value)

const toRequest = (f: FormState, saved?: Cluster): ClusterRequest => ({
  name: f.name,
  bootstrapServers: f.servers.split(/[\s,]+/).filter(Boolean),
  readOnly: f.readOnly,
  color: f.color,
  tls: {
    enabled: f.tls,
    skipVerify: f.skipVerify,
    caCert: f.caCert,
    clientCert: f.clientCert,
    clientKey: secret(f.clientKey, saved?.tls.hasClientKey),
  },
  sasl: {
    mechanism: f.mechanism,
    username: f.username,
    password: secret(f.password, saved?.sasl.hasPassword),
  },
  schemaRegistry: {
    url: f.registry,
    username: f.registryUsername,
    password: secret(f.registryPassword, saved?.schemaRegistry.hasPassword),
  },
  // The server checks whether a saved password still fits the address.
  connect: f.connect.map(({ name, url, username, password }) => ({ name, url, username, password: password || undefined })),
})

/** The dialog at /clusters/new and /clusters/:clusterId/edit. */
export function ClusterDialog() {
  const { clusterId } = useParams()
  const navigate = useNavigate()
  const { data: clusters } = useQuery(clustersQuery)
  const cluster = clusters?.find((c) => c.id === clusterId)
  const admin = useCan('admin')
  const editable = admin && (!clusterId || (cluster && !cluster.managed))

  useEffect(() => {
    if (clusters && !editable) void navigate('/clusters', { replace: true })
  }, [clusters, editable, navigate])

  if (!clusters || !editable) return null
  const close = () => void navigate('/clusters')
  return (
    <FormDialog title={cluster ? `Edit ${cluster.name}` : 'Add cluster'} onClose={close}>
      <ClusterForm key={clusterId} cluster={cluster} onClose={close} />
    </FormDialog>
  )
}

function ClusterForm({ cluster, onClose }: { cluster?: Cluster; onClose: () => void }) {
  const [form, setForm] = useState(() => initialState(cluster))
  const navigate = useNavigate()
  const formRef = useRef<HTMLFormElement>(null)
  const save = useSaveCluster(cluster?.id)
  const test = useTestCluster(cluster?.id)

  const error = save.error ?? test.error
  const field = error instanceof ApiError ? error.field : undefined
  const errorFor = (name: string) => (field === name ? error?.message : undefined)

  useEffect(() => {
    if (error) formRef.current?.querySelector<HTMLElement>('[aria-invalid]')?.focus()
  }, [error])

  function set<K extends keyof FormState>(key: K, value: FormState[K]) {
    setForm((f) => ({ ...f, [key]: value }))
    // Old results no longer describe what is on screen.
    save.reset()
    test.reset()
  }

  return (
    <form
      ref={formRef}
      noValidate
      className="flex min-h-0 flex-col"
      onSubmit={(e) => {
        e.preventDefault()
        test.reset()
        save.mutate(toRequest(form, cluster), {
          onSuccess: (saved) => void navigate(cluster ? '/clusters' : clusterPath(saved.id, 'brokers')),
        })
      }}
    >
      <div className="space-y-5 overflow-y-auto p-5">
        <Field label="Name" error={errorFor('name')}>
          {(control) => (
            <Input
              {...control}
              autoFocus
              autoComplete="off"
              placeholder="Production"
              value={form.name}
              onChange={(e) => set('name', e.target.value)}
            />
          )}
        </Field>
        <Field
          label="Bootstrap servers"
          hint="One or more host:port addresses, separated by commas."
          error={errorFor('bootstrapServers')}
        >
          {(control) => (
            <Input
              {...control}
              autoComplete="off"
              spellCheck={false}
              className="font-mono text-[13px]"
              placeholder="kafka-1:9092, kafka-2:9092"
              value={form.servers}
              onChange={(e) => set('servers', e.target.value)}
            />
          )}
        </Field>
        <Field
          label="Color"
          hint="Marks this cluster on every page, such as red for production."
          error={errorFor('color')}
        >
          {(control) => (
            <div className="flex items-center gap-2.5">
              <Select {...control} value={form.color} onChange={(e) => set('color', e.target.value as FormState['color'])}>
                <option value="">None</option>
                {Object.entries(clusterColors).map(([color, { label }]) => (
                  <option key={color} value={color}>
                    {label}
                  </option>
                ))}
              </Select>
              <ClusterMark color={form.color} className="size-5 rounded-md" />
            </div>
          )}
        </Field>
        <Checkbox
          label="Read-only"
          hint="Kafscope will refuse every change to this cluster."
          checked={form.readOnly}
          onChange={(e) => set('readOnly', e.target.checked)}
        />

        <div className="space-y-4 border-t pt-5">
          <Field label="Login (SASL)" error={errorFor('sasl.mechanism')}>
            {(control) => (
              <Select
                {...control}
                value={form.mechanism}
                onChange={(e) => set('mechanism', e.target.value as Mechanism)}
              >
                <option value="">No login</option>
                <option value="PLAIN">PLAIN</option>
                <option value="SCRAM-SHA-256">SCRAM-SHA-256</option>
                <option value="SCRAM-SHA-512">SCRAM-SHA-512</option>
              </Select>
            )}
          </Field>
          {form.mechanism && (
            <div className="grid gap-4 sm:grid-cols-2">
              <Field label="Username" error={errorFor('sasl.username')}>
                {(control) => (
                  <Input
                    {...control}
                    autoComplete="off"
                    value={form.username}
                    onChange={(e) => set('username', e.target.value)}
                  />
                )}
              </Field>
              <Field
                label="Password"
                hint={cluster?.sasl.hasPassword ? 'Leave empty to keep the saved password.' : undefined}
                error={errorFor('sasl.password')}
              >
                {(control) => (
                  <Input
                    {...control}
                    type="password"
                    autoComplete="new-password"
                    value={form.password}
                    onChange={(e) => set('password', e.target.value)}
                  />
                )}
              </Field>
            </div>
          )}
          {form.mechanism === 'PLAIN' && !form.tls && (
            <p className="border-l-2 border-ring pl-3 text-xs leading-relaxed">
              Without TLS, PLAIN sends the password unencrypted over the network.
            </p>
          )}
        </div>

        <div className="space-y-4 border-t pt-5">
          <Checkbox label="Use TLS (SSL)" checked={form.tls} onChange={(e) => set('tls', e.target.checked)} />
          {form.tls && (
            <>
              <Checkbox
                label="Skip certificate verification"
                hint="Accepts any certificate, so someone on the network could pose as your cluster. Use it for testing only."
                checked={form.skipVerify}
                onChange={(e) => set('skipVerify', e.target.checked)}
              />
              <PemField
                label="CA certificate"
                hint="PEM text. Leave empty for a certificate from a public authority."
                error={errorFor('tls.caCert')}
                value={form.caCert}
                onChange={(v) => set('caCert', v)}
              />
              <PemField
                label="Client certificate"
                hint="PEM text. Only needed if your cluster asks clients for one."
                error={errorFor('tls.clientCert')}
                value={form.clientCert}
                onChange={(v) => set('clientCert', v)}
              />
              {form.clientCert && (
                <PemField
                  label="Client private key"
                  hint={cluster?.tls.hasClientKey ? 'Leave empty to keep the saved key.' : 'PEM text, not encrypted.'}
                  error={errorFor('tls.clientKey')}
                  value={form.clientKey}
                  onChange={(v) => set('clientKey', v)}
                />
              )}
            </>
          )}
        </div>

        <div className="space-y-4 border-t pt-5">
          <Field
            label="Schema Registry"
            hint="Optional. Shows Avro and Protobuf messages as readable JSON."
            error={errorFor('schemaRegistry.url')}
          >
            {(control) => (
              <Input
                {...control}
                autoComplete="off"
                spellCheck={false}
                className="font-mono text-[13px]"
                placeholder="http://schema-registry:8081"
                value={form.registry}
                onChange={(e) => set('registry', e.target.value)}
              />
            )}
          </Field>
          {form.registry.trim() && (
            <div className="grid gap-4 sm:grid-cols-2">
              <Field label="Registry username" hint="Leave empty for no login.">
                {(control) => (
                  <Input
                    {...control}
                    autoComplete="off"
                    value={form.registryUsername}
                    onChange={(e) => set('registryUsername', e.target.value)}
                  />
                )}
              </Field>
              <Field
                label="Registry password"
                hint={cluster?.schemaRegistry.hasPassword ? 'Leave empty to keep the saved password.' : undefined}
                error={errorFor('schemaRegistry.password')}
              >
                {(control) => (
                  <Input
                    {...control}
                    type="password"
                    autoComplete="new-password"
                    value={form.registryPassword}
                    onChange={(e) => set('registryPassword', e.target.value)}
                  />
                )}
              </Field>
            </div>
          )}
          {form.registryUsername && form.registry.trim().toLowerCase().startsWith('http:') && (
            <p className="border-l-2 border-ring pl-3 text-xs leading-relaxed">
              With http, the password is sent unencrypted over the network.
            </p>
          )}
        </div>

        <ConnectFields rows={form.connect} onChange={(rows) => set('connect', rows)} errorFor={errorFor} />
      </div>

      <div className="border-t p-4 pl-5">
        {/* Always there, so screen readers announce changes. */}
        <div role="status" className="leading-relaxed not-empty:mb-4">
          {error && !field && <p className="border-l-2 border-destructive pl-3">{error.message}</p>}
          {test.data && (
            <div className="space-y-1 border-l-2 border-success pl-3">
              <p>Connected. The cluster has {plural(test.data.brokers, 'broker')}.{test.data.schemaRegistry && ' The Schema Registry works too.'}{test.data.connect && ' Kafka Connect works too.'}</p>
              {test.data.warnings.map((w) => (
                <p key={w}>{w}</p>
              ))}
            </div>
          )}
        </div>
        <div className="flex flex-wrap gap-2">
          <Button
            variant="outline"
            disabled={test.isPending}
            onClick={() => {
              save.reset()
              test.mutate(toRequest(form, cluster))
            }}
          >
            {test.isPending ? 'Testing' : 'Test connection'}
          </Button>
          <div className="ml-auto flex gap-2">
            <Button variant="outline" onClick={onClose}>
              Cancel
            </Button>
            <Button type="submit" disabled={save.isPending}>
              {cluster ? 'Save changes' : 'Add cluster'}
            </Button>
          </div>
        </div>
      </div>
    </form>
  )
}

interface PemFieldProps {
  label: string
  hint: string
  error?: string
  value: string
  onChange: (value: string) => void
}

const PemField = ({ label, hint, error, value, onChange }: PemFieldProps) => (
  <Field label={label} hint={hint} error={error}>
    {(control) => (
      <Textarea
        {...control}
        rows={3}
        spellCheck={false}
        autoComplete="off"
        className="font-mono text-xs"
        value={value}
        onChange={(e) => onChange(e.target.value)}
      />
    )}
  </Field>
)
