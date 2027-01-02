import { useQuery } from '@tanstack/react-query'
import { ChevronDown, ChevronUp, CopyPlus, X } from 'lucide-react'
import { Dialog } from 'radix-ui'
import { useEffect, useRef, type KeyboardEvent } from 'react'
import { Link } from 'react-router'
import { Fact, Facts } from '@/components/facts'
import { Button } from '@/components/ui/button'
import { clustersQuery } from '@/features/clusters/api'
import { clusterPath } from '@/features/clusters/current-cluster'
import { formatBytes, formatTime } from '@/lib/format'
import { messageQuery, type Failure, type Message } from './api'
import { ChangeView } from './change-view'
import { DataView } from './data-view'

interface Props {
  clusterId: string
  topic: string
  message: Message
  /** Left out at the first and last message. */
  onPrevious?: () => void
  onNext?: () => void
  /** Gets the complete message. Left out where Kafscope can't write. */
  onCopy?: (message: Message) => void
  onClose: () => void
}

const isCut = (m: Message) => [m.key, m.value, ...m.headers.map((h) => h.value)].some((d) => d?.truncated || d?.decoded?.truncated)

/** Shows one message next to the list, which stays usable. */
export function MessagePanel({ clusterId, topic, message, onPrevious, onNext, onCopy, onClose }: Props) {
  const cut = isCut(message)
  const full = useQuery({ ...messageQuery(clusterId, topic, message), enabled: cut })
  const m = (cut && full.data) || message
  // Only the original is copied, so a cut decoded text does not matter.
  const incomplete = [m.key, m.value, ...m.headers.map((h) => h.value)].some((d) => d?.truncated)
  const { data: clusters } = useQuery(clustersQuery)
  // Without the list there is no reason to suggest one.
  const hasRegistry = clusters?.find((c) => c.id === clusterId)?.schemaRegistry.url !== ''

  const panel = useRef<HTMLDivElement>(null)
  const id = `${message.partition}/${message.offset}`
  // The focused element can disappear with the old message, or be in the list.
  // J, K and Escape only work while the focus is in here.
  useEffect(() => {
    if (!panel.current?.contains(document.activeElement)) panel.current?.focus()
  }, [id])

  const onKeyDown = (e: KeyboardEvent) => {
    if (e.ctrlKey || e.metaKey || e.altKey) return
    if (e.key === 'j') onNext?.()
    if (e.key === 'k') onPrevious?.()
  }

  return (
    <Dialog.Root open modal={false} onOpenChange={(open) => !open && onClose()}>
      <Dialog.Portal>
        <Dialog.Content
          ref={panel}
          aria-describedby={undefined}
          onInteractOutside={(e) => e.preventDefault()}
          onKeyDown={onKeyDown}
          className="fixed inset-y-0 right-0 z-30 flex w-[min(36rem,100vw)] flex-col border-l border-input bg-popover text-popover-foreground shadow-2xl outline-none"
        >
          <div className="flex h-14 shrink-0 items-center gap-1 border-b pr-3 pl-5">
            <Dialog.Title className="mr-auto text-base font-semibold">Message</Dialog.Title>
            {onCopy && (
              <Button
                variant="outline"
                className="mr-1 max-sm:w-8 max-sm:px-0"
                // A part of a message must not be sent as if it was all of it.
                disabled={incomplete}
                title={incomplete ? 'Only complete messages can be copied' : undefined}
                onClick={() => onCopy(m)}
              >
                <CopyPlus />
                <span className="max-sm:sr-only">Copy to new message</span>
              </Button>
            )}
            <Button
              variant="ghost"
              size="icon"
              aria-label="Previous message"
              title="Previous message (K)"
              disabled={!onPrevious}
              onClick={onPrevious}
            >
              <ChevronUp />
            </Button>
            <Button
              variant="ghost"
              size="icon"
              aria-label="Next message"
              title="Next message (J)"
              disabled={!onNext}
              onClick={onNext}
            >
              <ChevronDown />
            </Button>
            <Dialog.Close asChild>
              <Button variant="ghost" size="icon" aria-label="Close">
                <X />
              </Button>
            </Dialog.Close>
          </div>
          <div key={id} className="space-y-5 overflow-y-auto p-5">
            <Facts>
              <Fact label="Time">
                <span className="tabular-nums">{formatTime(m.timestamp)}</span>
              </Fact>
              <Fact label="Partition">{m.partition}</Fact>
              <Fact label="Offset">
                <span className="font-mono text-[13px]">{m.offset}</span>
              </Fact>
            </Facts>
            {cut && !full.data && (
              <p role="status" className="text-muted-foreground">
                {full.isError ? `Only the start is shown. ${full.error.message}` : 'Loading the full message'}
              </p>
            )}
            {(full.data?.value?.truncated || full.data?.value?.decoded?.truncated) && (
              <p className="text-muted-foreground">
                Only the start is shown, because the value is very long ({formatBytes(full.data.value.size)}).
              </p>
            )}
            {m.failure && <FailureView clusterId={clusterId} failure={m.failure} />}
            <ChangeView data={m.value} />
            <DataView label="Key" data={m.key} none="This message has no key." hasRegistry={hasRegistry} />
            <DataView
              label="Value"
              data={m.value}
              none="No value. In a compacted topic this deletes the key."
              hasRegistry={hasRegistry}
            />
            <section>
              <h3 className="mb-1.5 font-medium">Headers</h3>
              {m.headers.length === 0 ? (
                <p className="text-muted-foreground">None</p>
              ) : (
                <dl className="grid grid-cols-[auto_1fr] gap-x-5 gap-y-1.5 font-mono text-[13px]">
                  {m.headers.map((h, i) => (
                    // The same header can appear more than once.
                    <div key={i} className="contents">
                      <dt className="text-muted-foreground">{h.key}</dt>
                      <dd className="wrap-anywhere">{h.value ? (h.value.text ?? h.value.base64) : 'null'}</dd>
                    </div>
                  ))}
                </dl>
              )}
            </section>
          </div>
        </Dialog.Content>
      </Dialog.Portal>
    </Dialog.Root>
  )
}

/** Why an application gave up on this message, and where it came from. */
function FailureView({ clusterId, failure: f }: { clusterId: string; failure: Failure }) {
  const place = f.topic + (f.partition === null ? '' : `, partition ${f.partition}`) + (f.offset === null ? '' : `, offset ${f.offset}`)
  // Without a partition and offset this opens the newest messages.
  const at =
    f.partition === null || f.offset === null
      ? ''
      : `?${new URLSearchParams({ from: 'offset', partition: `${f.partition}`, offset: `${f.offset}` })}`
  return (
    <section className="border-l-2 border-destructive pl-3">
      <h3 className="mb-1 font-medium">Why it failed</h3>
      <p className="leading-relaxed break-words">{f.error || 'The headers have no error message.'}</p>
      <dl className="mt-2 grid grid-cols-[auto_1fr] gap-x-5 gap-y-1">
        {f.exception && (
          <>
            <dt className="text-muted-foreground">Exception</dt>
            <dd className="font-mono text-[13px] break-all">{f.exception}</dd>
          </>
        )}
        {f.topic && (
          <>
            <dt className="text-muted-foreground">Came from</dt>
            <dd className="break-all">
              <Link
                className="underline underline-offset-4"
                to={clusterPath(clusterId, `messages/${encodeURIComponent(f.topic)}${at}`)}
              >
                {place}
              </Link>
            </dd>
          </>
        )}
        {f.consumer && (
          <>
            <dt className="text-muted-foreground">Consumer</dt>
            <dd className="font-mono text-[13px] break-all">{f.consumer}</dd>
          </>
        )}
      </dl>
    </section>
  )
}
