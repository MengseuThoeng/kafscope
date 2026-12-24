import { useEffect, useRef, useState, type SubmitEvent } from 'react'
import { Button } from '@/components/ui/button'
import { FormDialog } from '@/components/ui/dialog'
import { Field, Select } from '@/components/ui/field'
import { CurrentCluster } from '@/features/clusters/cluster-label'
import { formatNumber, formatTime, plural } from '@/lib/format'
import { exportMessages, type Exported } from './api'

interface Props {
  clusterId: string
  topic: string
  /** The parameters of what Browse shows. */
  query: string
  onClose: () => void
}

export function ExportDialog({ clusterId, topic, query, onClose }: Props) {
  const [format, setFormat] = useState<'json' | 'csv'>('json')
  const [limit, setLimit] = useState('1000')
  const [state, setState] = useState<{ running?: true; error?: string; done?: Exported }>({})
  const abort = useRef<AbortController>(null)
  // Closing the dialog also stops the server from reading on.
  useEffect(() => () => abort.current?.abort(), [])

  const submit = async (e: SubmitEvent) => {
    e.preventDefault()
    const { signal } = (abort.current = new AbortController())
    setState({ running: true })
    try {
      const done = await exportMessages(clusterId, topic, { query, format, limit }, signal)
      if (signal.aborted) return
      save(done)
      setState({ done })
    } catch (err) {
      if (!signal.aborted) setState({ error: (err as Error).message })
    }
  }

  return (
    <FormDialog title="Export messages" onClose={onClose}>
      <form onSubmit={(e) => void submit(e)}>
        <div className="space-y-4 p-5">
          <p className="leading-relaxed text-muted-foreground">
            From <span className="font-mono text-[13px] break-all text-foreground">{topic}</span> on <CurrentCluster />,{' '}
            {describe(new URLSearchParams(query))}. Long messages are exported in full.
          </p>
          <div className="grid gap-4 sm:grid-cols-2">
            <Field
              label="Format"
              hint={format === 'json' ? 'A list with one object for each message.' : 'Opens in Excel and other spreadsheets.'}
            >
              {(control) => (
                <Select {...control} autoFocus value={format} onChange={(e) => setFormat(e.target.value as 'json' | 'csv')}>
                  <option value="json">JSON</option>
                  <option value="csv">CSV</option>
                </Select>
              )}
            </Field>
            <Field label="Export up to">
              {(control) => (
                <Select {...control} value={limit} onChange={(e) => setLimit(e.target.value)}>
                  {['100', '1000', '10000'].map((n) => (
                    <option key={n} value={n}>
                      {formatNumber(Number(n))} messages
                    </option>
                  ))}
                </Select>
              )}
            </Field>
          </div>
          <p role="status" className="leading-relaxed">
            {state.running && 'Reading messages. This takes up to 15 seconds.'}
            {state.done && result(state.done)}
          </p>
          {state.error && (
            <p role="alert" className="leading-relaxed text-destructive">
              {state.error}
            </p>
          )}
        </div>
        <div className="flex justify-end gap-2 border-t px-5 py-3">
          <Button variant="outline" onClick={onClose}>
            {state.running ? 'Cancel' : 'Close'}
          </Button>
          <Button type="submit" disabled={state.running}>
            {state.running ? 'Exporting' : 'Export'}
          </Button>
        </div>
      </form>
    </FormDialog>
  )
}

/** Says in words what the export contains, such as "newest first, where status = paid". */
function describe(p: URLSearchParams) {
  const start = {
    newest: 'newest first',
    oldest: 'oldest first',
    time: `starting at ${formatTime(Number(p.get('time')))}`,
    offset: `starting at offset ${p.get('offset')}`,
  }[p.get('from') ?? 'newest']
  return [
    start,
    p.has('partition') && `only partition ${p.get('partition')}`,
    p.has('search') && `with “${p.get('search')}”`,
    p.has('where') && `where ${p.get('where')}`,
  ]
    .filter(Boolean)
    .join(', ')
}

function result({ messages, scanned, stopped, unavailable }: Exported) {
  const missing = unavailable > 0 ? ` ${plural(unavailable, 'offline partition')} could not be read.` : ''
  const all = `Exported ${plural(messages, 'message')}.`
  switch (stopped) {
    case 'scan_limit':
      return `${all} It stopped after searching ${formatNumber(scanned)}, so there may be more. Start from a later time or offset to go on.${missing}`
    case 'timeout':
      return `${all} It stopped after 15 seconds, so there may be more.${missing}`
    case 'limit':
      return `${all} There may be more.${missing}`
    default:
      return `${all} That is everything.${missing}`
  }
}

function save({ file, name }: Exported) {
  const url = URL.createObjectURL(file)
  const link = document.createElement('a')
  link.href = url
  link.download = name
  link.click()
  // The browser needs the address for a moment after the click.
  setTimeout(() => URL.revokeObjectURL(url), 10_000)
}
