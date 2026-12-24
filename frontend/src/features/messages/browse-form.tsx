import { Download } from 'lucide-react'
import { useId, useState, type SubmitEvent } from 'react'
import { Button } from '@/components/ui/button'
import { Input, Select } from '@/components/ui/field'
import { toLocalInput } from '@/lib/format'
import type { From } from './api'
import { WhereField } from './where-field'

const fields = ['from', 'partition', 'offset', 'time', 'search', 'where', 'limit'] as const
export type Draft = Record<(typeof fields)[number], string>

export const readDraft = (params: URLSearchParams): Draft => ({
  from: params.get('from') ?? 'newest',
  partition: params.get('partition') ?? '',
  offset: params.get('offset') ?? '',
  time: params.get('time') ?? '',
  search: params.get('search') ?? '',
  where: params.get('where') ?? '',
  limit: params.get('limit') ?? '100',
})

/** The parameters for a draft, or null if something is still missing. */
export function toParams(d: Draft): string | null {
  const params = new URLSearchParams()
  if (d.from !== 'newest') params.set('from', d.from)
  if (d.partition) params.set('partition', d.partition)
  if (d.from === 'offset') {
    if (!d.offset || !d.partition) return null
    params.set('offset', d.offset)
  }
  if (d.from === 'time') {
    if (!d.time) return null
    params.set('time', d.time)
  }
  if (d.search.trim()) params.set('search', d.search.trim())
  if (d.where.trim()) params.set('where', d.where.trim())
  if (d.limit !== '100') params.set('limit', d.limit)
  return `${params}`
}

interface Props {
  /** What the page shows now. */
  params: URLSearchParams
  /** Null while unknown. */
  partitions: number[] | null
  reading: boolean
  /** What the server says is wrong with the conditions. */
  whereError?: string
  onRead: (params: string) => void
  onStop: () => void
  /** Left out while there is nothing to export. */
  onExport?: () => void
}

/** Lists apply at once, typed text applies with Enter or the button. */
export function BrowseForm({ params, partitions, reading, whereError, onRead, onStop, onExport }: Props) {
  const [draft, setDraft] = useState(() => readDraft(params))
  const [error, setError] = useState<string>()
  const errorId = useId()
  // Follows the address when the user goes back or forward.
  const [shown, setShown] = useState(`${params}`)
  if (shown !== `${params}`) {
    setShown(`${params}`)
    setDraft(readDraft(params))
    setError(undefined)
  }

  const type = (change: Partial<Draft>) => {
    setDraft({ ...draft, ...change })
    setError(undefined)
  }
  const choose = (change: Partial<Draft>) => {
    const next = { ...draft, ...change }
    // Every partition has its own offsets, so one must be chosen.
    if (next.from === 'offset' && !next.partition) next.partition = `${partitions?.[0] ?? 0}`
    setDraft(next)
    setError(undefined)
    const query = toParams(next)
    if (query !== null) onRead(query)
  }
  const submit = (e: SubmitEvent) => {
    e.preventDefault()
    // The draft is empty when the text is not a number, so ask the input itself.
    const invalid = e.currentTarget.querySelector<HTMLInputElement>('input:invalid')
    if (invalid) {
      setError(draft.from === 'time' ? 'Enter a date and time.' : 'Enter a whole number, 0 or more.')
      invalid.focus()
      return
    }
    const query = toParams(draft)
    if (query !== null) onRead(query)
  }

  return (
    <form noValidate onSubmit={submit} className="mb-3 flex flex-wrap items-center gap-2">
      <Input
        data-page-search
        type="search"
        aria-label="Search messages"
        placeholder="Search in messages"
        maxLength={200}
        className="w-56"
        value={draft.search}
        onChange={(e) => type({ search: e.target.value })}
      />
      <WhereField
        value={draft.where}
        onChange={(where) => type({ where })}
        error={draft.where.trim() === (params.get('where') ?? '') ? whereError : undefined}
      />
      <Select
        aria-label="Start from"
        className="w-auto"
        value={draft.from}
        onChange={(e) => choose({ from: e.target.value as From })}
      >
        <option value="newest">Newest first</option>
        <option value="oldest">Oldest first</option>
        <option value="time">From a time</option>
        <option value="offset">From an offset</option>
      </Select>
      {draft.from === 'time' && (
        <Input
          type="datetime-local"
          step="1"
          aria-label="Time"
          aria-invalid={!!error || undefined}
          aria-describedby={error && errorId}
          required
          autoFocus={!draft.time}
          className="w-auto"
          value={draft.time && toLocalInput(Number(draft.time))}
          onChange={(e) => type({ time: e.target.value && `${new Date(e.target.value).getTime()}` })}
        />
      )}
      {draft.from === 'offset' && (
        <Input
          type="number"
          min={0}
          aria-label="Offset"
          aria-invalid={!!error || undefined}
          aria-describedby={error && errorId}
          placeholder="Offset"
          required
          autoFocus={!draft.offset}
          className="w-32"
          value={draft.offset}
          onChange={(e) => type({ offset: e.target.value })}
        />
      )}
      <Select
        aria-label="Partition"
        className="w-auto"
        value={draft.partition}
        onChange={(e) => choose({ partition: e.target.value })}
      >
        {draft.from !== 'offset' && <option value="">All partitions</option>}
        {(partitions ?? (draft.partition ? [Number(draft.partition)] : [])).map((p) => (
          <option key={p} value={p}>
            Partition {p}
          </option>
        ))}
      </Select>
      <Select
        aria-label="Messages per page"
        className="w-auto"
        value={draft.limit}
        onChange={(e) => choose({ limit: e.target.value })}
      >
        {[...new Set(['50', '100', '500', '1000', draft.limit])].map((n) => (
          <option key={n} value={n}>
            {n} per page
          </option>
        ))}
      </Select>
      {reading ? (
        <Button variant="outline" onClick={onStop}>
          Stop
        </Button>
      ) : (
        <Button type="submit">Read</Button>
      )}
      {onExport && (
        <Button variant="ghost" onClick={onExport}>
          <Download />
          Export
        </Button>
      )}
      {error && (
        <p id={errorId} role="alert" className="order-last basis-full text-xs text-destructive">
          {error}
        </p>
      )}
    </form>
  )
}
