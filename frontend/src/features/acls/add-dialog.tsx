import { useState, type SubmitEvent } from 'react'
import { Button } from '@/components/ui/button'
import { FormDialog } from '@/components/ui/dialog'
import { Checkbox, Field, Input, Select } from '@/components/ui/field'
import { CurrentCluster } from '@/features/clusters/cluster-label'
import { ApiError } from '@/lib/api'
import { plural } from '@/lib/format'
import { operationLabel, resources, useChangeRules, useCheckRules, type Resource, type Rule } from './api'
import { RuleText, Warnings } from './rule-text'

type Purpose = 'read' | 'send' | 'other'

interface Target {
  name: string
  pattern: string
}

const purposes: Record<Purpose, { label: string; hint: string }> = {
  read: { label: 'Read messages', hint: 'For consumers. They need a topic and their consumer group.' },
  send: { label: 'Send messages', hint: 'For producers.' },
  other: { label: 'Something else', hint: 'Choose each operation yourself, or deny something.' },
}

interface Props {
  clusterId: string
  /** Fills in the page this was opened from. */
  topic?: string
  group?: string
  onClose: () => void
}

export function AddDialog({ clusterId, topic: onTopic = '', group: onGroup = '', onClose }: Props) {
  const [user, setUser] = useState('')
  const [purpose, setPurpose] = useState<Purpose>('read')
  const [topic, setTopic] = useState<Target>({ name: onTopic, pattern: 'LITERAL' })
  const [group, setGroup] = useState<Target>({ name: onGroup, pattern: 'LITERAL' })
  const [transactions, setTransactions] = useState<Target>({ name: '', pattern: 'LITERAL' })
  const [allow, setAllow] = useState(true)
  const [resource, setResource] = useState<Resource>(onGroup ? 'GROUP' : 'TOPIC')
  const [target, setTarget] = useState<Target>({ name: onTopic || onGroup, pattern: 'LITERAL' })
  const [operations, setOperations] = useState<string[]>([])
  const [host, setHost] = useState('*')
  const [reviewing, setReviewing] = useState<Rule[]>()
  const check = useCheckRules(clusterId)
  const add = useChangeRules(clusterId, 'POST')

  const rules = (): Rule[] => {
    const name = user.trim()
    // Some authorizers know other kinds than users, such as `Group:admins`.
    const principal = /^[A-Z]\w*:/.test(name) ? name : `User:${name}`
    const rule = (resource: Resource, on: Target, ...operations: string[]): Rule => {
      // Only * means every name. As the start of a name it would never match.
      const text = on.name.trim()
      return { principal, allow: true, host: '*', resource, name: text, pattern: text === '*' ? 'LITERAL' : on.pattern, operations }
    }
    if (purpose === 'read') return [rule('TOPIC', topic, 'READ'), rule('GROUP', group, 'READ')]
    if (purpose === 'send') {
      const out = [rule('TOPIC', topic, 'WRITE')]
      if (transactions.name.trim()) out.push(rule('TRANSACTIONAL_ID', transactions, 'WRITE'))
      return out
    }
    const on = resource === 'CLUSTER' ? { name: 'kafka-cluster', pattern: 'LITERAL' } : target
    return [{ ...rule(resource, on, ...operations), allow, host: host.trim() }]
  }
  const submit = (e: SubmitEvent) => {
    e.preventDefault()
    if (reviewing) {
      add.mutate(reviewing, { onSuccess: onClose })
      return
    }
    const list = rules()
    check.mutate(list, { onSuccess: () => setReviewing(list) })
  }

  if (reviewing && check.data) {
    const { total, existing, warnings } = check.data
    return (
      <FormDialog title="Add permissions" onClose={onClose}>
        <form onSubmit={submit} className="space-y-4 overflow-y-auto p-5">
          <p className="text-muted-foreground">
            This is added to <CurrentCluster />:
          </p>
          <ul className="space-y-2">
            {reviewing.map((r) => (
              <li key={r.resource} className="leading-relaxed">
                <RuleText rule={r} />
              </li>
            ))}
          </ul>
          {existing > 0 && (
            <p role="status">
              {existing === total
                ? 'All of this exists already, so there is nothing to add.'
                : `${plural(existing, 'operation')} of ${total} exist already and stay as they are.`}
            </p>
          )}
          <Warnings warnings={warnings} />
          {add.error && (
            <p role="alert" className="text-destructive">
              {add.error.message}
            </p>
          )}
          <div className="flex justify-end gap-2">
            <Button
              variant="outline"
              onClick={() => {
                add.reset()
                setReviewing(undefined)
              }}
            >
              Back
            </Button>
            <Button type="submit" autoFocus disabled={add.isPending || existing === total}>
              Add permissions
            </Button>
          </div>
        </form>
      </FormDialog>
    )
  }

  const field = check.error instanceof ApiError ? check.error.field : undefined
  // With several names in the form only the message says which one is meant.
  const shown = field === 'principal' || (purpose === 'other' && ['name', 'host', 'operations'].includes(field ?? ''))
  const errorFor = (name: string) => (shown && field === name ? check.error?.message : undefined)
  return (
    <FormDialog title="Add permissions" onClose={onClose}>
      <form noValidate onSubmit={submit} onChange={() => check.isError && check.reset()} className="space-y-4 overflow-y-auto p-5">
        <Field
          label="User"
          error={errorFor('principal')}
          hint="The name the application signs in to Kafka with, or * for everyone. With a TLS certificate it is the whole subject, such as CN=orders-app."
        >
          {(control) => (
            <Input
              {...control}
              autoFocus
              autoComplete="off"
              spellCheck={false}
              className="font-mono text-[13px]"
              value={user}
              onChange={(e) => setUser(e.target.value)}
            />
          )}
        </Field>
        <Field label="May do" hint={purposes[purpose].hint}>
          {(control) => (
            <Select {...control} value={purpose} onChange={(e) => setPurpose(e.target.value as Purpose)}>
              {Object.entries(purposes).map(([value, { label }]) => (
                <option key={value} value={value}>
                  {label}
                </option>
              ))}
            </Select>
          )}
        </Field>
        {purpose !== 'other' && <TargetFields label="Topic" value={topic} onChange={setTopic} />}
        {purpose === 'read' && <TargetFields label="Consumer group" value={group} onChange={setGroup} />}
        {purpose === 'send' && (
          <TargetFields
            label="Transactional ID"
            hint="Only for producers that use transactions. Leave it empty otherwise."
            value={transactions}
            onChange={setTransactions}
          />
        )}
        {purpose === 'other' && (
          <>
            <div className="grid gap-4 sm:grid-cols-2">
              <Field label="Access" hint={allow ? undefined : 'A denial wins over every permission.'}>
                {(control) => (
                  <Select {...control} value={allow ? 'allow' : 'deny'} onChange={(e) => setAllow(e.target.value === 'allow')}>
                    <option value="allow">Allow</option>
                    <option value="deny">Deny</option>
                  </Select>
                )}
              </Field>
              <Field label="On">
                {(control) => (
                  <Select
                    {...control}
                    value={resource}
                    onChange={(e) => {
                      const next = e.target.value as Resource
                      setResource(next)
                      setOperations((old) => old.filter((o) => resources[next].operations.includes(o)))
                    }}
                  >
                    {Object.entries(resources).map(([value, { label }]) => (
                      <option key={value} value={value}>
                        {label}
                      </option>
                    ))}
                  </Select>
                )}
              </Field>
            </div>
            {resource !== 'CLUSTER' && (
              <TargetFields label={resources[resource].label} error={errorFor('name')} value={target} onChange={setTarget} />
            )}
            <fieldset>
              <legend className="mb-2 font-medium">Operations</legend>
              <div className="grid grid-cols-2 gap-2 sm:grid-cols-3">
                {resources[resource].operations.map((o) => (
                  <Checkbox
                    key={o}
                    label={operationLabel(o)}
                    checked={operations.includes(o)}
                    onChange={(e) =>
                      setOperations(resources[resource].operations.filter((other) => (other === o ? e.target.checked : operations.includes(other))))
                    }
                  />
                ))}
              </div>
              {errorFor('operations') && <p className="mt-1.5 text-xs text-destructive">{errorFor('operations')}</p>}
            </fieldset>
            <Field label="From address" error={errorFor('host')} hint="One IP address, or * for any.">
              {(control) => (
                <Input
                  {...control}
                  spellCheck={false}
                  className="font-mono text-[13px]"
                  value={host}
                  onChange={(e) => setHost(e.target.value)}
                />
              )}
            </Field>
          </>
        )}
        {check.error && (
          <p role="alert" className="text-destructive">
            {shown ? 'Fix the problem above, then try again.' : check.error.message}
          </p>
        )}
        <div className="flex justify-end gap-2">
          <Button variant="outline" onClick={onClose}>
            Cancel
          </Button>
          <Button type="submit" disabled={check.isPending}>
            Review
          </Button>
        </div>
      </form>
    </FormDialog>
  )
}

interface TargetProps {
  label: string
  hint?: string
  error?: string
  value: Target
  onChange: (value: Target) => void
}

function TargetFields({ label, hint = 'A name, or * for all.', error, value, onChange }: TargetProps) {
  return (
    <div className="grid grid-cols-[1fr_9rem] gap-2">
      <Field label={label} hint={hint} error={error}>
        {(control) => (
          <Input
            {...control}
            autoComplete="off"
            spellCheck={false}
            className="font-mono text-[13px]"
            value={value.name}
            onChange={(e) => onChange({ ...value, name: e.target.value })}
          />
        )}
      </Field>
      <Field label="Match">
        {(control) => (
          <Select
            {...control}
            aria-label={`Match for ${label.toLowerCase()}`}
            value={value.pattern}
            onChange={(e) => onChange({ ...value, pattern: e.target.value })}
          >
            <option value="LITERAL">Exact name</option>
            <option value="PREFIXED">Starts with</option>
          </Select>
        )}
      </Field>
    </div>
  )
}
