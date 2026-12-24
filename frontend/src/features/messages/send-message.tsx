import { useQuery } from '@tanstack/react-query'
import { Plus, Send, X } from 'lucide-react'
import { useState, type SubmitEvent } from 'react'
import { Link } from 'react-router'
import { Button } from '@/components/ui/button'
import { FormDialog } from '@/components/ui/dialog'
import { Checkbox, Field, Input, Select, Textarea } from '@/components/ui/field'
import type { Cluster } from '@/features/clusters/api'
import { clusterPath } from '@/features/clusters/current-cluster'
import { topicQuery } from '@/features/topics/api'
import { ApiError } from '@/lib/api'
import { formatNumber } from '@/lib/format'
import { formatJson } from '@/lib/json'
import { useSendMessage, type OutData, type Sent } from './api'

type Format = 'text' | 'json' | 'base64'

/** Opens the send dialog. Shows nothing where Kafscope can't write. */
export function SendMessageButton({ cluster, topic, variant }: { cluster: Cluster; topic: string; variant?: 'outline' }) {
  const [open, setOpen] = useState(false)
  const details = useQuery({ ...topicQuery(cluster.id, topic), refetchInterval: false })
  if (cluster.readOnly || !details.data || details.data.internal) return null
  return (
    <>
      <Button variant={variant} className="max-sm:w-8 max-sm:px-0" onClick={() => setOpen(true)}>
        <Send />
        {/* Only the icon on phones, so that the page title keeps its room. */}
        <span className="max-sm:sr-only">Send message</span>
      </Button>
      {open && (
        <SendMessageDialog
          clusterId={cluster.id}
          topic={topic}
          partitions={details.data.partitionList.map((p) => p.id)}
          onClose={() => setOpen(false)}
        />
      )}
    </>
  )
}

const base64 = /^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$/

/** Checks the value in its format. Returns the data to send, or an error to show. */
export function readValue(text: string, format: Format): { data: OutData } | { error: string } {
  if (format === 'json' && formatJson(text) === null) {
    return { error: 'This is not valid JSON. Fix it, or send it as text.' }
  }
  if (format === 'base64') {
    const compact = text.replace(/\s/g, '')
    return base64.test(compact) ? { data: { base64: compact } } : { error: 'This is not valid base64.' }
  }
  // JSON is sent as typed, so large numbers stay exact.
  return { data: { text } }
}

interface Props {
  clusterId: string
  topic: string
  partitions: number[]
  onClose: () => void
}

/** The form stays filled after sending, so that similar messages are quick to send. */
export function SendMessageDialog({ clusterId, topic, partitions, onClose }: Props) {
  const send = useSendMessage(clusterId, topic)
  const [partition, setPartition] = useState('')
  const [key, setKey] = useState('')
  const [format, setFormat] = useState<Format>('text')
  const [value, setValue] = useState('')
  const [noValue, setNoValue] = useState(false)
  const [headers, setHeaders] = useState<{ key: string; value: string }[]>([])
  const [valueError, setValueError] = useState<string>()
  const [sent, setSent] = useState<Sent>()

  const error = send.error
  const field = error instanceof ApiError ? error.field : undefined
  const errorFor = (f: string) => (field === f ? error?.message : undefined)
  const shownByField = field === 'partition' || field === 'key' || field === 'value' || field?.startsWith('headers.')

  const submit = (e: SubmitEvent) => {
    e.preventDefault()
    const read = noValue ? { data: null } : readValue(value, format)
    setValueError('error' in read ? read.error : undefined)
    if ('error' in read) return
    setSent(undefined)
    send.mutate(
      {
        partition: partition === '' ? null : Number(partition),
        key: key === '' ? null : { text: key },
        value: read.data,
        headers: headers.map((h) => ({ key: h.key, value: { text: h.value } })),
      },
      { onSuccess: setSent },
    )
  }
  const tidy = () => {
    const tokens = formatJson(value)
    if (tokens) setValue(tokens.map((t) => t.text).join(''))
    else setValueError('This is not valid JSON, so it can’t be formatted.')
  }
  const setHeader = (i: number, change: Partial<{ key: string; value: string }>) =>
    setHeaders(headers.map((h, j) => (j === i ? { ...h, ...change } : h)))

  return (
    <FormDialog title="Send message" onClose={onClose}>
      <form
        onSubmit={submit}
        // Ctrl+Enter sends from any field, the value too.
        onKeyDown={(e) => {
          if (e.key === 'Enter' && (e.ctrlKey || e.metaKey)) e.currentTarget.requestSubmit()
        }}
        className="flex min-h-0 flex-col"
      >
        <div className="space-y-4 overflow-y-auto p-5">
          <p className="leading-relaxed text-muted-foreground">
            To <span className="font-mono text-[13px] break-all text-foreground">{topic}</span>. Kafka stores it on
            every in-sync copy before this says it was sent.
          </p>
          <div className="grid gap-4 sm:grid-cols-2">
            <Field label="Key" hint="Leave empty for none." error={errorFor('key')}>
              {(control) => (
                <Input
                  {...control}
                  autoFocus
                  autoComplete="off"
                  spellCheck={false}
                  className="font-mono text-[13px]"
                  value={key}
                  onChange={(e) => setKey(e.target.value)}
                />
              )}
            </Field>
            <Field
              label="Partition"
              hint="By key sends equal keys to the same partition, as Kafka's own producer does."
              error={errorFor('partition')}
            >
              {(control) => (
                <Select {...control} value={partition} onChange={(e) => setPartition(e.target.value)}>
                  <option value="">By key</option>
                  {partitions.map((p) => (
                    <option key={p} value={p}>
                      Partition {p}
                    </option>
                  ))}
                </Select>
              )}
            </Field>
          </div>

          <Field label="Value" error={valueError ?? errorFor('value')}>
            {(control) => (
              <div className="space-y-2">
                <div className="flex flex-wrap items-center gap-x-4 gap-y-2">
                  <Select
                    aria-label="Value format"
                    className="w-auto"
                    disabled={noValue}
                    value={format}
                    onChange={(e) => {
                      setFormat(e.target.value as Format)
                      setValueError(undefined)
                    }}
                  >
                    <option value="text">Text</option>
                    <option value="json">JSON</option>
                    <option value="base64">Base64, for binary data</option>
                  </Select>
                  {format === 'json' && !noValue && (
                    <Button variant="ghost" onClick={tidy}>
                      Format JSON
                    </Button>
                  )}
                  <div className="ml-auto">
                    <Checkbox label="No value" checked={noValue} onChange={(e) => setNoValue(e.target.checked)} />
                  </div>
                </div>
                {noValue ? (
                  <p className="text-xs leading-relaxed text-muted-foreground">
                    Sends null as the value. On a compacted topic this deletes the key.
                  </p>
                ) : (
                  <Textarea
                    {...control}
                    rows={8}
                    spellCheck={false}
                    placeholder={format === 'json' ? '{"id": 1}' : undefined}
                    className="font-mono text-[13px]"
                    value={value}
                    onChange={(e) => {
                      setValue(e.target.value)
                      setValueError(undefined)
                    }}
                  />
                )}
              </div>
            )}
          </Field>

          <fieldset>
            <legend className="mb-1.5 font-medium">Headers</legend>
            <div className="space-y-2">
              {headers.map((h, i) => (
                <div key={i} className="flex items-start gap-2">
                  <Input
                    // Rows only appear through "Add header", so typing can start right away.
                    autoFocus
                    aria-label={`Header ${i + 1} name`}
                    aria-invalid={field === `headers.${i}.key` || undefined}
                    placeholder="Name"
                    spellCheck={false}
                    className="font-mono text-[13px] placeholder:font-sans"
                    value={h.key}
                    onChange={(e) => setHeader(i, { key: e.target.value })}
                  />
                  <Input
                    aria-label={`Header ${i + 1} value`}
                    placeholder="Value"
                    spellCheck={false}
                    className="font-mono text-[13px] placeholder:font-sans"
                    value={h.value}
                    onChange={(e) => setHeader(i, { value: e.target.value })}
                  />
                  <Button
                    variant="ghost"
                    size="icon"
                    aria-label={`Remove header ${i + 1}`}
                    onClick={() => setHeaders(headers.filter((_, j) => j !== i))}
                  >
                    <X />
                  </Button>
                </div>
              ))}
              {field?.startsWith('headers.') && <p className="text-xs text-destructive">{error?.message}</p>}
              <Button variant="ghost" onClick={() => setHeaders([...headers, { key: '', value: '' }])}>
                <Plus />
                Add header
              </Button>
            </div>
          </fieldset>
        </div>

        <div className="flex flex-wrap items-center justify-end gap-2 border-t px-5 py-3">
          {error && !shownByField && (
            <p role="alert" className="mr-auto basis-full text-destructive">
              {error.message}
            </p>
          )}
          <p role="status" className="mr-auto">
            {sent && (
              <>
                Sent to partition {sent.partition} at offset {formatNumber(sent.offset)}.{' '}
                <Link
                  to={clusterPath(
                    clusterId,
                    `messages/${encodeURIComponent(topic)}?from=offset&partition=${sent.partition}&offset=${sent.offset}`,
                  )}
                  className="underline underline-offset-4"
                  onClick={onClose}
                >
                  View it
                </Link>
              </>
            )}
          </p>
          <Button variant="outline" onClick={onClose}>
            Close
          </Button>
          <Button type="submit" disabled={send.isPending}>
            {send.isPending ? 'Sending' : 'Send message'}
          </Button>
        </div>
      </form>
    </FormDialog>
  )
}
