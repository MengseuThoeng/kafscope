import { useState, type SubmitEvent } from 'react'
import { Button } from '@/components/ui/button'
import { FormDialog } from '@/components/ui/dialog'
import { Field, Input } from '@/components/ui/field'
import { CurrentCluster } from '@/features/clusters/cluster-label'
import { ApiError } from '@/lib/api'
import { formatNumber, plural } from '@/lib/format'
import { useSetPartitions } from './api'

interface Props {
  clusterId: string
  topic: string
  current: number
  onClose: () => void
}

export function AddPartitionsDialog({ clusterId, topic, current, onClose }: Props) {
  const set = useSetPartitions(clusterId, topic)
  const [total, setTotal] = useState('')
  const added = Number(total) - current
  const valid = Number.isInteger(added) && added > 0
  const inField = set.error instanceof ApiError && set.error.field === 'total'

  const submit = (e: SubmitEvent) => {
    e.preventDefault()
    set.mutate(Number(total), { onSuccess: onClose })
  }

  return (
    <FormDialog title="Add partitions" onClose={onClose}>
      <form onSubmit={submit}>
        <div className="space-y-4 p-5">
          <p className="leading-relaxed text-muted-foreground">
            <span className="font-mono text-[13px] break-all text-foreground">{topic}</span> on <CurrentCluster /> has{' '}
            {plural(current, 'partition')}.
          </p>
          <Field
            label="New number of partitions"
            error={inField ? set.error?.message : undefined}
            hint={valid ? `Adds ${plural(added, 'partition')}.` : `Enter ${formatNumber(current + 1)} or more.`}
          >
            {(control) => (
              <Input
                {...control}
                autoFocus
                required
                type="number"
                min={current + 1}
                max={10_000}
                className="w-32"
                value={total}
                onChange={(e) => {
                  setTotal(e.target.value)
                  set.reset()
                }}
              />
            )}
          </Field>
          <div className="space-y-2 rounded-md border border-ring/60 p-3 leading-relaxed">
            <p className="font-medium">Check this first if your messages have keys</p>
            <p className="text-muted-foreground">
              New messages with the same key may go to another partition than the old ones, which stay where they are.
              Consumers can then read them out of order.
            </p>
            <p className="text-muted-foreground">
              You can't undo this. Kafka can only remove partitions by deleting the whole topic.
            </p>
          </div>
          {set.error && !inField && (
            <p role="alert" className="leading-relaxed text-destructive">
              {set.error.message}
            </p>
          )}
        </div>
        <div className="flex justify-end gap-2 border-t px-5 py-3">
          <Button variant="outline" onClick={onClose}>
            Cancel
          </Button>
          <Button type="submit" disabled={set.isPending || !valid}>
            {set.isPending ? 'Adding' : valid ? `Add ${plural(added, 'partition')}` : 'Add partitions'}
          </Button>
        </div>
      </form>
    </FormDialog>
  )
}
