import { useState } from 'react'
import { Button } from '@/components/ui/button'
import { FormDialog } from '@/components/ui/dialog'
import { Field, Input } from '@/components/ui/field'
import { CurrentCluster } from '@/features/clusters/cluster-label'
import { ApiError } from '@/lib/api'
import { useSaveRule, type Rule } from './api'

interface Props {
  clusterId: string
  /** The rule to edit. */
  rule?: Rule
  /** Filled in for a new rule. */
  group?: string
  onClose: () => void
  onSaved?: () => void
}

export function RuleDialog({ clusterId, rule, group: initial = '', onClose, onSaved }: Props) {
  const save = useSaveRule(clusterId)
  const [group, setGroup] = useState(rule?.group ?? initial)
  const [lag, setLag] = useState(`${rule?.lag ?? 1000}`)
  const [minutes, setMinutes] = useState(`${rule?.minutes ?? 5}`)
  const [checked, setChecked] = useState(false)
  const field = save.error instanceof ApiError ? save.error.field : undefined
  const whole = (value: string) => /^\d{1,15}$/.test(value.trim())
  const errorFor = (name: string, value?: string) =>
    checked && value !== undefined && !whole(value)
      ? 'Use a whole number, 0 or more.'
      : field === name
        ? save.error?.message
        : undefined

  return (
    <FormDialog title={rule ? 'Edit alert' : 'Add alert'} onClose={onClose}>
      <form
        noValidate
        className="space-y-4 p-5"
        onSubmit={(e) => {
          e.preventDefault()
          setChecked(true)
          if (!whole(lag) || !whole(minutes)) return
          save.mutate(
            { id: rule?.id, group, lag: Number(lag), minutes: Number(minutes) },
            {
              onSuccess: () => {
                onSaved?.()
                onClose()
              },
            },
          )
        }}
      >
        <p className="text-muted-foreground">
          Alerts when a consumer group on <CurrentCluster /> falls too far behind.
        </p>
        <Field
          label="Consumer group"
          hint="Use * for any text, such as billing-*, or only * for all groups."
          error={errorFor('group')}
        >
          {(control) => (
            <Input
              {...control}
              autoFocus={!initial}
              autoComplete="off"
              autoCapitalize="none"
              spellCheck={false}
              className="font-mono text-[13px]"
              value={group}
              onChange={(e) => setGroup(e.target.value)}
            />
          )}
        </Field>
        <div className="grid gap-4 sm:grid-cols-2">
          <Field label="More than this many messages behind" error={errorFor('lag', lag)}>
            {(control) => <Input {...control} inputMode="numeric" value={lag} onChange={(e) => setLag(e.target.value)} />}
          </Field>
          <Field
            label="For this many minutes"
            hint="So that a short peak is no alarm. 0 alerts at once."
            error={errorFor('minutes', minutes)}
          >
            {(control) => (
              <Input {...control} inputMode="numeric" value={minutes} onChange={(e) => setMinutes(e.target.value)} />
            )}
          </Field>
        </div>
        {save.error && !field && (
          <p role="alert" className="text-destructive">
            {save.error.message}
          </p>
        )}
        <div className="flex justify-end gap-2 pt-1">
          <Button variant="outline" onClick={onClose}>
            Cancel
          </Button>
          <Button type="submit" disabled={save.isPending}>
            {rule ? 'Save changes' : 'Add alert'}
          </Button>
        </div>
      </form>
    </FormDialog>
  )
}
