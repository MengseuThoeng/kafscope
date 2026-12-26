import { useState } from 'react'
import { Button } from '@/components/ui/button'
import { FormDialog } from '@/components/ui/dialog'
import { Field, Select } from '@/components/ui/field'
import { CurrentCluster } from '@/features/clusters/cluster-label'
import { levels, useSetCompatibility, type Level } from './api'

interface Props {
  clusterId: string
  /** Leave out for the default of all schemas. */
  subject?: string
  /** Empty if the schema follows the default. */
  level: Level | ''
  onClose: () => void
}

export function CompatibilityDialog({ clusterId, subject, level: now, onClose }: Props) {
  const [level, setLevel] = useState(now)
  const save = useSetCompatibility(clusterId, subject)
  return (
    <FormDialog title={subject === undefined ? 'Default compatibility rule' : 'Compatibility rule'} onClose={onClose}>
      <form
        className="space-y-4 p-5"
        onSubmit={(e) => {
          e.preventDefault()
          save.mutate(level, { onSuccess: onClose })
        }}
      >
        <p className="leading-relaxed text-muted-foreground">
          The rule says which changes the Schema Registry of <CurrentCluster /> accepts{' '}
          {subject === undefined ? (
            'for all schemas without a rule of their own, also for other applications that use it.'
          ) : (
            <>
              for new versions of <span className="font-mono text-[13px] break-all text-foreground">{subject}</span>.
            </>
          )}{' '}
          Versions that exist stay as they are.
        </p>
        <Field
          label="Rule"
          hint={level ? levels[level].hint : 'It changes together with the default.'}
          error={save.error?.message}
        >
          {(control) => (
            <Select {...control} value={level} onChange={(e) => setLevel(e.target.value as Level | '')}>
              {subject !== undefined && <option value="">Follow the default</option>}
              {Object.entries(levels).map(([value, { label }]) => (
                <option key={value} value={value}>
                  {label}
                </option>
              ))}
            </Select>
          )}
        </Field>
        <div className="flex justify-end gap-2">
          <Button variant="outline" onClick={onClose}>
            Cancel
          </Button>
          <Button type="submit" disabled={save.isPending || level === now}>
            Save rule
          </Button>
        </div>
      </form>
    </FormDialog>
  )
}
