import { useQuery } from '@tanstack/react-query'
import { useState } from 'react'
import { Button } from '@/components/ui/button'
import { FormDialog } from '@/components/ui/dialog'
import { Checkbox } from '@/components/ui/field'
import { CurrentCluster } from '@/features/clusters/cluster-label'
import { operationLabel, removalQuery, useChangeRules, type Rule } from './api'
import { RuleText, Warnings } from './rule-text'

export function RemoveDialog({ clusterId, rule, onClose }: { clusterId: string; rule: Rule; onClose: () => void }) {
  const [operations, setOperations] = useState(rule.operations)
  const chosen = { ...rule, operations }
  const check = useQuery(removalQuery(clusterId, chosen))
  const remove = useChangeRules(clusterId, 'DELETE')
  const error = remove.error ?? check.error
  return (
    <FormDialog title={rule.allow ? 'Remove permission' : 'Remove denial'} onClose={onClose}>
      <form
        className="space-y-4 overflow-y-auto p-5"
        onSubmit={(e) => {
          e.preventDefault()
          remove.mutate([chosen], { onSuccess: onClose })
        }}
      >
        <p className="leading-relaxed">
          <RuleText rule={rule} />
        </p>
        <p className="leading-relaxed text-muted-foreground">
          {rule.allow
            ? 'Applications that need this stop working right away, unless another rule allows it.'
            : 'The user can do this again if another rule allows it.'}{' '}
          This changes <CurrentCluster />.
        </p>
        {rule.operations.length > 1 && (
          <fieldset>
            <legend className="mb-2 font-medium">What to remove</legend>
            <div className="grid gap-2 sm:grid-cols-2">
              {rule.operations.map((o) => (
                <Checkbox
                  key={o}
                  label={operationLabel(o)}
                  checked={operations.includes(o)}
                  onChange={(e) =>
                    setOperations(rule.operations.filter((other) => (other === o ? e.target.checked : operations.includes(other))))
                  }
                />
              ))}
            </div>
          </fieldset>
        )}
        {operations.length > 0 && check.data && <Warnings warnings={check.data.warnings} />}
        {error && (
          <p role="alert" className="text-destructive">
            {error.message}
          </p>
        )}
        <div className="flex justify-end gap-2">
          <Button variant="outline" onClick={onClose}>
            Cancel
          </Button>
          {/* Waits for the warnings, so that nobody misses them. */}
          <Button
            type="submit"
            variant="destructive"
            disabled={remove.isPending || operations.length === 0 || check.isFetching || check.isError}
          >
            Remove
          </Button>
        </div>
      </form>
    </FormDialog>
  )
}
