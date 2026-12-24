import { useEffect, useRef, useState, type SubmitEvent } from 'react'
import { useNavigate } from 'react-router'
import { Button } from '@/components/ui/button'
import { FormDialog } from '@/components/ui/dialog'
import { Field, Input, Select, Textarea } from '@/components/ui/field'
import { clusterPath } from '@/features/clusters/current-cluster'
import { ApiError } from '@/lib/api'
import { useCreateTopic } from './api'

const day = 86_400_000

/** Reads "name=value" lines. Returns the first line that is not one as `bad`. */
export function parseSettings(text: string): { configs: Record<string, string>; bad?: string } {
  const configs: Record<string, string> = {}
  for (const line of text.split('\n').map((l) => l.trim())) {
    if (!line) continue
    const at = line.indexOf('=')
    if (at < 1) return { configs, bad: line }
    configs[line.slice(0, at).trim()] = line.slice(at + 1).trim()
  }
  return { configs }
}

export function CreateTopicDialog({ clusterId, onClose }: { clusterId: string; onClose: () => void }) {
  const navigate = useNavigate()
  const create = useCreateTopic(clusterId)
  const [name, setName] = useState('')
  const [partitions, setPartitions] = useState('')
  const [replication, setReplication] = useState('')
  const [cleanup, setCleanup] = useState('')
  const [retention, setRetention] = useState('')
  const [settings, setSettings] = useState('')
  const [badLine, setBadLine] = useState<string>()
  const [badNumber, setBadNumber] = useState<string>()
  const formRef = useRef<HTMLFormElement>(null)

  const error = create.error
  const field = error instanceof ApiError ? error.field : undefined
  const errorFor = (f: string) =>
    badNumber === f ? 'Use a whole number, 1 or more.' : field === f ? error?.message : undefined
  const shownByField = ['name', 'partitions', 'replication'].includes(field ?? '')

  useEffect(() => {
    if (error || badNumber || badLine !== undefined) {
      formRef.current?.querySelector<HTMLElement>('[aria-invalid]')?.focus()
    }
  }, [error, badNumber, badLine])

  const submit = (e: SubmitEvent) => {
    e.preventDefault()
    create.reset()
    // The state is empty when the text is not a number, so ask the input itself.
    const number = formRef.current?.querySelector<HTMLInputElement>('input[type="number"]:invalid')?.name
    setBadNumber(number)
    const { configs, bad } = parseSettings(settings)
    setBadLine(bad)
    if (number || bad !== undefined) return
    create.mutate(
      {
        name: name.trim(),
        partitions: partitions ? Number(partitions) : undefined,
        replication: replication ? Number(replication) : undefined,
        configs: {
          ...(cleanup && { 'cleanup.policy': cleanup }),
          ...(retention && cleanup !== 'compact' && { 'retention.ms': retention }),
          ...configs,
        },
      },
      {
        onSuccess: (t) => void navigate(clusterPath(clusterId, `topics/${encodeURIComponent(t.name)}`)),
      },
    )
  }

  return (
    <FormDialog title="Create topic" onClose={onClose}>
      <form ref={formRef} noValidate onSubmit={submit} className="flex min-h-0 flex-col">
        <div className="space-y-4 overflow-y-auto p-5">
          <Field label="Name" error={errorFor('name')}>
            {(control) => (
              <Input
                {...control}
                autoFocus
                autoComplete="off"
                spellCheck={false}
                className="font-mono text-[13px]"
                value={name}
                onChange={(e) => setName(e.target.value)}
              />
            )}
          </Field>
          <div className="grid gap-4 sm:grid-cols-2">
            <Field
              label="Partitions"
              error={errorFor('partitions')}
              hint="More partitions let more consumers share the work. You can't reduce them later."
            >
              {(control) => (
                <Input
                  {...control}
                  name="partitions"
                  type="number"
                  min={1}
                  placeholder="Cluster default"
                  value={partitions}
                  onChange={(e) => setPartitions(e.target.value)}
                />
              )}
            </Field>
            <Field
              label="Copies"
              error={errorFor('replication')}
              hint="Each copy is on a different broker, so there can't be more copies than brokers."
            >
              {(control) => (
                <Input
                  {...control}
                  name="replication"
                  type="number"
                  min={1}
                  placeholder="Cluster default"
                  value={replication}
                  onChange={(e) => setReplication(e.target.value)}
                />
              )}
            </Field>
            <Field label="Cleanup">
              {(control) => (
                <Select {...control} value={cleanup} onChange={(e) => setCleanup(e.target.value)}>
                  <option value="">Cluster default</option>
                  <option value="delete">Delete old messages</option>
                  <option value="compact">Keep the latest per key</option>
                  <option value="compact,delete">Both</option>
                </Select>
              )}
            </Field>
            {cleanup !== 'compact' && (
              <Field label="Keep messages for">
                {(control) => (
                  <Select {...control} value={retention} onChange={(e) => setRetention(e.target.value)}>
                    <option value="">Cluster default</option>
                    <option value={day / 24}>1 hour</option>
                    <option value={day}>1 day</option>
                    <option value={7 * day}>7 days</option>
                    <option value={30 * day}>30 days</option>
                    <option value={-1}>Forever</option>
                  </Select>
                )}
              </Field>
            )}
          </div>
          <Field
            label="Other settings"
            hint="Optional. One name=value per line."
            error={badLine === undefined ? undefined : `Write "${badLine}" as name=value.`}
          >
            {(control) => (
              <Textarea
                {...control}
                rows={3}
                spellCheck={false}
                placeholder="min.insync.replicas=2"
                className="font-mono text-[13px]"
                value={settings}
                onChange={(e) => setSettings(e.target.value)}
              />
            )}
          </Field>
        </div>
        <div className="flex flex-wrap items-center justify-end gap-2 border-t px-5 py-3">
          {error && !shownByField && (
            <p role="alert" className="mr-auto basis-full text-destructive">
              {error.message}
            </p>
          )}
          <Button variant="outline" onClick={onClose}>
            Cancel
          </Button>
          <Button type="submit" disabled={create.isPending}>
            {create.isPending ? 'Creating topic' : 'Create topic'}
          </Button>
        </div>
      </form>
    </FormDialog>
  )
}
