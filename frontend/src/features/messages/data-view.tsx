import { Check, Copy } from 'lucide-react'
import { useMemo, useState } from 'react'
import { Button } from '@/components/ui/button'
import { formatBytes } from '@/lib/format'
import { formatJson, type Token } from '@/lib/json'
import type { Data } from './api'

/** One line for a table cell. */
export function DataPreview({ data }: { data: Data | null }) {
  if (!data) return <span className="text-muted-foreground">None</span>
  const text = data.decoded?.text ?? data.text
  if (text === undefined) return <span className="text-muted-foreground">Binary, {formatBytes(data.size)}</span>
  if (text === '') return <span className="text-muted-foreground">Empty</span>
  // Only the start fits, and 8 KB in each of 1,000 rows would be slow.
  return <span className="font-mono text-[13px]">{text.slice(0, 300)}</span>
}

const colors: Record<Token['kind'], string | undefined> = {
  key: undefined,
  string: 'text-success',
  literal: 'text-ring',
  plain: 'text-muted-foreground',
}
// More coloured parts than this make the page slow.
const maxTokens = 20_000

const typeNames = { avro: 'Avro', protobuf: 'Protobuf', json: 'JSON Schema' }

/** A zero byte and a small number, as at the start of data with a schema ID. */
const looksEncoded = (data: Data) => data.size > 5 && data.base64?.startsWith('AA')

interface Props {
  label: string
  data: Data | null
  /** Shown when there is no data. */
  none: string
  /** False if the cluster has no Schema Registry. */
  hasRegistry: boolean
}

/** A key or value in full. JSON is indented and data with a schema decoded, but both can be shown as they were sent. */
export function DataView({ label, data, none, hasRegistry }: Props) {
  const [raw, setRaw] = useState(false)
  const decoded = data?.decoded
  const text = decoded?.text ?? data?.text
  const json = useMemo(() => (text === undefined ? null : formatJson(text)), [text])
  const isObject = json !== null && json.length > 1
  const shown = isObject && !raw ? json : null
  const isDecoded = decoded?.text !== undefined
  const showsBinary = data?.text === undefined && (!isDecoded || raw)
  const plain = (raw ? undefined : decoded?.text) ?? data?.text ?? data?.base64 ?? ''

  return (
    <section>
      <div className="mb-1.5 flex h-8 items-center gap-2">
        <h3 className="font-medium">{label}</h3>
        {data && (
          <span className="text-xs text-muted-foreground">
            {formatBytes(data.size)}
            {isDecoded && !raw && decoded.type && `, ${typeNames[decoded.type]} with schema ${decoded.schemaId}`}
            {showsBinary && ', binary, shown as Base64'}
          </span>
        )}
        <div className="ml-auto flex items-center">
          {(isObject || isDecoded) && (
            <Button variant="ghost" aria-pressed={raw} onClick={() => setRaw(!raw)}>
              {raw ? (isDecoded ? 'Decode' : 'Format') : 'Show original'}
            </Button>
          )}
          {plain && <CopyButton label={label} text={shown ? shown.map((t) => t.text).join('') : plain} />}
        </div>
      </div>
      {decoded?.problem && <p className="mb-2 border-l-2 border-ring pl-3 leading-relaxed">{decoded.problem}</p>}
      {data && !hasRegistry && looksEncoded(data) && (
        <p className="mb-2 border-l-2 border-ring pl-3 leading-relaxed">
          This may be Avro or Protobuf. To read it, add a Schema Registry to this cluster.
        </p>
      )}
      {!data || data.size === 0 || (isDecoded && !plain) ? (
        <p className="text-muted-foreground">{data ? 'Empty' : none}</p>
      ) : (
        <pre className="rounded-md border bg-background p-3 font-mono text-[13px] leading-relaxed break-words whitespace-pre-wrap">
          {!shown
            ? plain
            : shown.length > maxTokens
              ? shown.map((t) => t.text).join('')
              : shown.map((t, i) => (
                  <span key={i} className={colors[t.kind]}>
                    {t.text}
                  </span>
                ))}
        </pre>
      )}
    </section>
  )
}

function CopyButton({ label, text }: { label: string; text: string }) {
  const [copied, setCopied] = useState(false)
  // Browsers only offer the clipboard on HTTPS and localhost.
  if (!navigator.clipboard) return null
  return (
    <Button
      variant="ghost"
      size="icon"
      aria-label={copied ? 'Copied' : `Copy ${label.toLowerCase()}`}
      onClick={() => {
        void navigator.clipboard.writeText(text).then(() => {
          setCopied(true)
          setTimeout(() => setCopied(false), 1500)
        })
      }}
    >
      {copied ? <Check /> : <Copy />}
    </Button>
  )
}
