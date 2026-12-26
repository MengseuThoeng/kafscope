import { useState, type SubmitEvent } from 'react'
import { Button } from '@/components/ui/button'
import { FormDialog } from '@/components/ui/dialog'
import { Field, Input, Select } from '@/components/ui/field'
import { Table } from '@/components/ui/table'
import { CurrentCluster } from '@/features/clusters/cluster-label'
import { formatNumber, plural } from '@/lib/format'
import { cn } from '@/lib/utils'
import { isShare, usePreviewReset, useResetOffsets, type GroupDetails, type OffsetChange, type Reset, type ResetTo } from './api'

const targets: [ResetTo, string][] = [
  ['earliest', 'The oldest message'],
  ['latest', 'After the newest message'],
  ['time', 'A date and time'],
  ['offset', 'An offset'],
  ['shift', 'Back or forward'],
]

const valueErrors = {
  time: 'Enter a date and time.',
  offset: 'Enter a whole number, 0 or more.',
  shift: 'Enter how many messages to move, such as -100 or 100.',
}

interface Props {
  clusterId: string
  group: GroupDetails
  onClose: () => void
  onReset: (partitions: number) => void
}

/**
 * Reset is two steps: a preview of every partition that changes, then the
 * typed name. Changing the form throws the preview away.
 */
export function ResetDialog({ clusterId, group, onClose, onReset }: Props) {
  const preview = usePreviewReset(clusterId, group.name)
  const reset = useResetOffsets(clusterId, group.name)
  const [topic, setTopic] = useState('')
  const [partition, setPartition] = useState('')
  const [to, setTo] = useState<ResetTo>('earliest')
  const [value, setValue] = useState('')
  const [valueError, setValueError] = useState<string>()
  const [typed, setTyped] = useState('')
  const [previewed, setPreviewed] = useState<{ request: string; changes: OffsetChange[] }>()

  const topics = [...new Set(group.offsets.map((o) => o.topic))]
  const partitions = group.offsets.filter((o) => o.topic === topic).map((o) => o.partition)
  const request: Reset = {
    ...(topic && { topic }),
    ...(topic && partition && { partition: Number(partition) }),
    to,
    ...(to === 'offset' && { offset: Number(value) }),
    ...(to === 'shift' && { shift: Number(value) }),
    ...(to === 'time' && value && { time: new Date(value).toISOString() }),
  }
  const shown = previewed?.request === JSON.stringify(request) ? previewed.changes : undefined
  const share = isShare(group)
  const moves = (c: OffsetChange) => c.new !== c.current || (share && !untouched(group, c))
  const moving = shown?.filter(moves) ?? []
  const needsValue = to === 'offset' || to === 'shift' || to === 'time'
  const error = shown ? reset.error : preview.error

  // Any change to the form starts over from the preview.
  const edit = <T,>(set: (v: T) => void) => (v: T) => {
    set(v)
    setValueError(undefined)
    setTyped('')
    preview.reset()
    reset.reset()
  }

  const submit = (e: SubmitEvent) => {
    e.preventDefault()
    if (!shown) {
      // The state is empty when the text is not a number, so ask the input itself.
      const invalid = e.currentTarget.querySelector<HTMLInputElement>('input:invalid')
      if (invalid && needsValue) {
        setValueError(valueErrors[to])
        invalid.focus()
        return
      }
      preview.mutate(request, { onSuccess: (r) => setPreviewed({ request: JSON.stringify(request), changes: r.changes }) })
    } else if (typed === group.name) {
      reset.mutate({ ...request, confirm: typed }, { onSuccess: (r) => onReset(r.changes.filter(moves).length) })
    }
  }

  return (
    <FormDialog title="Reset offsets" onClose={onClose}>
      <form noValidate onSubmit={submit} className="flex min-h-0 flex-col">
        <div className="space-y-4 overflow-y-auto p-5">
          <p className="leading-relaxed text-muted-foreground">
            Choose where <span className="font-mono text-[13px] break-all text-foreground">{group.name}</span> on{' '}
            <CurrentCluster /> continues reading. Nothing changes until you confirm.
          </p>
          <div className="grid gap-4 sm:grid-cols-2">
            <Field label="Topic">
              {(control) => (
                <Select
                  {...control}
                  value={topic}
                  onChange={(e) => {
                    edit(setTopic)(e.target.value)
                    setPartition('')
                  }}
                >
                  <option value="">All topics of the group</option>
                  {topics.map((t) => (
                    <option key={t} value={t}>
                      {t}
                    </option>
                  ))}
                </Select>
              )}
            </Field>
            <Field label="Partition">
              {(control) => (
                <Select
                  {...control}
                  disabled={!topic}
                  value={partition}
                  onChange={(e) => edit(setPartition)(e.target.value)}
                >
                  <option value="">All partitions</option>
                  {partitions.map((p) => (
                    <option key={p} value={p}>
                      Partition {p}
                    </option>
                  ))}
                </Select>
              )}
            </Field>
            <Field label="Move to">
              {(control) => (
                <Select
                  {...control}
                  value={to}
                  onChange={(e) => {
                    edit(setTo)(e.target.value as ResetTo)
                    setValue('')
                  }}
                >
                  {targets.map(([v, label]) => (
                    <option key={v} value={v}>
                      {label}
                    </option>
                  ))}
                </Select>
              )}
            </Field>
            {needsValue && (
              <Field
                label={{ time: 'Date and time', offset: 'Offset', shift: 'Messages' }[to]}
                hint={
                  {
                    time: 'The first message at or after this time, in your time zone.',
                    offset: 'The same offset in every partition chosen.',
                    shift: 'A negative number reads messages again, a positive one skips them.',
                  }[to]
                }
                error={valueError}
              >
                {(control) => (
                  <Input
                    {...control}
                    required
                    type={to === 'time' ? 'datetime-local' : 'number'}
                    step={to === 'time' ? 1 : undefined}
                    min={to === 'offset' ? 0 : undefined}
                    placeholder={to === 'shift' ? '-100' : undefined}
                    className={cn(to !== 'time' && 'font-mono text-[13px]')}
                    value={value}
                    onChange={(e) => edit(setValue)(e.target.value)}
                  />
                )}
              </Field>
            )}
          </div>

          {shown && <Preview all={shown} changes={moving} share={share} />}
          {moving.length > 0 && (
            <Field
              label="Type the group name to confirm"
              hint={<span className="font-mono break-all select-all">{group.name}</span>}
            >
              {(control) => (
                <Input
                  {...control}
                  autoFocus
                  autoComplete="off"
                  spellCheck={false}
                  className="font-mono text-[13px]"
                  value={typed}
                  onChange={(e) => setTyped(e.target.value)}
                />
              )}
            </Field>
          )}
        </div>
        <div className="flex flex-wrap items-center justify-end gap-2 border-t px-5 py-3">
          {error && (
            <p role="alert" className="mr-auto basis-full text-destructive">
              {error.message}
            </p>
          )}
          <Button variant="outline" onClick={onClose}>
            Cancel
          </Button>
          {shown ? (
            <Button
              type="submit"
              variant="destructive"
              disabled={reset.isPending || moving.length === 0 || typed !== group.name}
            >
              {reset.isPending ? 'Resetting offsets' : 'Reset offsets'}
            </Button>
          ) : (
            <Button type="submit" disabled={preview.isPending}>
              {preview.isPending ? 'Working out changes' : 'Preview changes'}
            </Button>
          )}
        </div>
      </form>
    </FormDialog>
  )
}

/** In a share group, messages after the start offset can be done already. A reset brings them back even if the start stays. */
function untouched(group: GroupDetails, c: OffsetChange) {
  const o = group.offsets.find((o) => o.topic === c.topic && o.partition === c.partition)
  return !!o && o.committed !== null && o.end !== null && o.lag === o.end - o.committed
}

/** Lists only the partitions that move. */
function Preview({ all, changes, share }: { all: OffsetChange[]; changes: OffsetChange[]; share: boolean }) {
  const staying = all.length - changes.length
  if (changes.length === 0) {
    return (
      <p role="status" className="text-muted-foreground">
        {all.length === 0
          ? 'No partition has a committed offset to move from. Pick another place to move to.'
          : 'Nothing would change: every partition is there already.'}
      </p>
    )
  }
  let again = 0
  let skipped = 0
  for (const c of changes) {
    if (c.current === null) continue
    if (c.new < c.current) again += c.current - c.new
    else skipped += c.new - c.current
  }
  const effects = [again && `read ${plural(again, 'message')} again`, skipped && `skip ${plural(skipped, 'message')}`]
    .filter(Boolean)
    .join(' and ')
  const clamped = changes.some((c) => c.clamped)
  return (
    <div role="status">
      <p className="mb-2 leading-relaxed">
        Moves {plural(changes.length, 'partition')}.{' '}
        {share
          ? 'The group gets every message from the new offset on, also those that are done already, and skips the ones before it.'
          : effects ? `The group will ${effects}.` : 'The partitions with an offset stay where they are.'}
        {clamped && ' Some offsets did not exist, so they move to the nearest one that does.'}
        {staying > 0 && ` ${plural(staying, 'other partition')} ${staying === 1 ? 'stays' : 'stay'} where ${staying === 1 ? 'it is' : 'they are'}.`}
      </p>
      <div className="rounded-md border px-3">
        <Table>
          <thead>
            <tr>
              <th scope="col">Topic</th>
              <th scope="col">Partition</th>
              <th scope="col" className="text-right">
                Now
              </th>
              <th scope="col" className="text-right">
                After
              </th>
            </tr>
          </thead>
          <tbody className="[&_tr:last-child]:border-0">
            {changes.map((c) => (
              <tr key={`${c.topic}/${c.partition}`}>
                <td className="font-mono text-[13px] break-all">{c.topic}</td>
                <td className="tabular-nums">{c.partition}</td>
                <td className="text-right font-mono text-[13px]">
                  {c.current === null ? <span className="font-sans text-muted-foreground">None</span> : formatNumber(c.current)}
                </td>
                <td className="text-right font-mono text-[13px] font-semibold">
                  {formatNumber(c.new)}
                </td>
              </tr>
            ))}
          </tbody>
        </Table>
      </div>
    </div>
  )
}
