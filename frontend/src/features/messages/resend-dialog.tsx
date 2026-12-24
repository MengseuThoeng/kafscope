import { useState, type SubmitEvent } from 'react'
import { useQuery } from '@tanstack/react-query'
import { Link } from 'react-router'
import { Button } from '@/components/ui/button'
import { FormDialog } from '@/components/ui/dialog'
import { Field, Input, Select } from '@/components/ui/field'
import { CurrentCluster } from '@/features/clusters/cluster-label'
import { clusterPath } from '@/features/clusters/current-cluster'
import { formatNumber, plural } from '@/lib/format'
import { resendPreviewQuery, useResend, type Message, type ResendResult } from './api'
import { idOf } from './message-table'

const suffix = /[-_.]*(dlt|dlq|dead[-_.]?letters?([-_.]?(queue|topic))?)$/i

/** True for the usual names of dead letter topics. */
export const isDeadLetterTopic = (topic: string) => suffix.test(topic)

interface Props {
  clusterId: string
  topic: string
  messages: Message[]
  /** Gets the messages that Kafka confirmed. The dialog stays open to show the result. */
  onSent: (ids: string[]) => void
  onClose: () => void
}

/** Previews where the messages go, sends them, and shows what happened. */
export function ResendDialog({ clusterId, topic, messages, onSent, onClose }: Props) {
  const known = messages.some((m) => m.failure?.topic)
  const [original, setOriginal] = useState(known)
  const [typed, setTyped] = useState(() => (isDeadLetterTopic(topic) ? topic.replace(suffix, '') : ''))
  /** The topic to preview. Empty means the original ones, undefined that none is chosen yet. */
  const [to, setTo] = useState<string | undefined>(known ? '' : undefined)
  const wanted = original ? '' : typed.trim()
  const current = to === wanted
  const positions = messages.map(({ partition, offset }) => ({ partition, offset }))
  const preview = useQuery({
    ...resendPreviewQuery(clusterId, topic, { messages: positions, to: to ?? '' }),
    enabled: to !== undefined && current,
  })
  const send = useResend(clusterId, topic)
  const plan = current ? preview.data : undefined
  const count = plan?.targets.reduce((sum, t) => sum + t.messages, 0) ?? 0

  const submit = (e: SubmitEvent) => {
    e.preventDefault()
    if (!current) {
      if (original || wanted) setTo(wanted)
      return
    }
    if (preview.isError) {
      void preview.refetch()
      return
    }
    if (count === 0 || send.isPending) return
    send.mutate(
      { messages: positions, to: wanted },
      {
        onSuccess: (r) => {
          const left = new Set(r.notSent.map((n) => `${n.partition}/${n.offset}`))
          onSent(messages.map(idOf).filter((id) => !left.has(id)))
        },
      },
    )
  }

  if (send.data) return <Result clusterId={clusterId} result={send.data} onClose={onClose} />

  const error = send.error ?? (current ? preview.error : null)
  return (
    <FormDialog title="Send back" onClose={onClose}>
      <form onSubmit={submit} className="flex min-h-0 flex-col">
        <div className="space-y-4 overflow-y-auto p-5">
          <p className="leading-relaxed text-muted-foreground">
            Sends {plural(messages.length, 'message')} from{' '}
            <span className="font-mono text-[13px] break-all text-foreground">{topic}</span> on <CurrentCluster /> again,
            with exactly the same key and value.
          </p>
          <Field label="Send to">
            {(control) => (
              <Select
                {...control}
                value={original ? 'original' : 'other'}
                onChange={(e) => {
                  setOriginal(e.target.value === 'original')
                  if (e.target.value === 'original') setTo('')
                  send.reset()
                }}
              >
                <option value="original" disabled={!known}>
                  {known ? 'The topic each message came from' : 'The topic each message came from (not in the headers)'}
                </option>
                <option value="other">Another topic</option>
              </Select>
            )}
          </Field>
          {!original && (
            <Field label="Topic">
              {(control) => (
                <Input
                  {...control}
                  autoComplete="off"
                  spellCheck={false}
                  className="font-mono text-[13px]"
                  value={typed}
                  onChange={(e) => {
                    setTyped(e.target.value)
                    send.reset()
                  }}
                />
              )}
            </Field>
          )}
          {to !== undefined && current && preview.isFetching && (
            <p role="status" className="text-muted-foreground">
              Checking the messages
            </p>
          )}
          {plan && !preview.isFetching && (
            <div role="status" className="space-y-4">
              {count === 0 ? (
                <p>None of these messages can be sent.</p>
              ) : (
                <Targets targets={plan.targets} />
              )}
              <NotSent title="Stays out" items={plan.notSent} />
              {plan.removedHeaders.length > 0 && (
                <details>
                  <summary className="cursor-pointer text-muted-foreground">
                    Removes {plural(plan.removedHeaders.length, 'header')} about the failure
                  </summary>
                  <ul className="mt-2 space-y-1 font-mono text-[13px] break-all">
                    {plan.removedHeaders.map((h) => (
                      <li key={h}>{h}</li>
                    ))}
                  </ul>
                </details>
              )}
              {count > 0 && (
                <p className="border-l-2 border-ring pl-3 leading-relaxed">
                  Fix the cause first, or they will fail again. The messages also stay in this topic, because Kafka can't
                  remove single ones, so sending them twice makes duplicates.
                </p>
              )}
            </div>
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
          {plan ? (
            <Button type="submit" disabled={count === 0 || send.isPending || preview.isFetching}>
              {send.isPending ? 'Sending' : `Send ${plural(count, 'message')}`}
            </Button>
          ) : (
            <Button type="submit" disabled={(!original && !wanted) || preview.isFetching}>
              {current && preview.isError ? 'Try again' : 'Preview'}
            </Button>
          )}
        </div>
      </form>
    </FormDialog>
  )
}

function Targets({ targets }: { targets: ResendResult['targets'] }) {
  return (
    <ul className="divide-y rounded-md border px-3">
      {targets.map((t) => (
        <li key={t.topic} className="flex items-baseline justify-between gap-4 py-2">
          <span className="font-mono text-[13px] break-all">{t.topic}</span>
          <span className="whitespace-nowrap tabular-nums">{plural(t.messages, 'message')}</span>
        </li>
      ))}
    </ul>
  )
}

/** Groups the messages by reason, since many often share one. */
function NotSent({ title, items }: { title: string; items: ResendResult['notSent'] }) {
  if (items.length === 0) return null
  const byReason = new Map<string, ResendResult['notSent']>()
  for (const n of items) byReason.set(n.reason, [...(byReason.get(n.reason) ?? []), n])
  return (
    <div>
      <h3 className="mb-1.5 font-medium">
        {title}: {plural(items.length, 'message')}
      </h3>
      <ul className="space-y-2">
        {[...byReason].map(([reason, list]) => (
          <li key={reason} className="leading-relaxed">
            {reason}
            <span className="block text-xs text-muted-foreground">
              {list
                .slice(0, 5)
                .map((n) => `Partition ${n.partition}, offset ${n.offset}`)
                .join('; ')}
              {list.length > 5 && ` and ${formatNumber(list.length - 5)} more`}
            </span>
          </li>
        ))}
      </ul>
    </div>
  )
}

function Result({ clusterId, result, onClose }: { clusterId: string; result: ResendResult; onClose: () => void }) {
  const count = result.targets.reduce((sum, t) => sum + t.messages, 0)
  return (
    <FormDialog title="Send back" onClose={onClose}>
      <div role="status" className="space-y-4 overflow-y-auto p-5">
        {count === 0 ? (
          <p>No message was sent.</p>
        ) : (
          <>
            <p>Sent {plural(count, 'message')}. Kafka has stored them.</p>
            <ul className="divide-y rounded-md border px-3">
              {result.targets.map((t) => (
                <li key={t.topic} className="flex items-baseline justify-between gap-4 py-2">
                  <Link
                    className="font-mono text-[13px] break-all underline underline-offset-4"
                    to={clusterPath(clusterId, `messages/${encodeURIComponent(t.topic)}`)}
                  >
                    {t.topic}
                  </Link>
                  <span className="whitespace-nowrap tabular-nums">{plural(t.messages, 'message')}</span>
                </li>
              ))}
            </ul>
          </>
        )}
        <NotSent title="Not sent" items={result.notSent} />
      </div>
      <div className="flex justify-end border-t px-5 py-3">
        <Button onClick={onClose}>Done</Button>
      </div>
    </FormDialog>
  )
}
