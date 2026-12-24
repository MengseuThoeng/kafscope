import { useQuery } from '@tanstack/react-query'
import { useState, type SubmitEvent } from 'react'
import { useSearchParams } from 'react-router'
import { EmptyState } from '@/components/page'
import { Button } from '@/components/ui/button'
import { Input, Select } from '@/components/ui/field'
import { StatusDot, type Tone } from '@/components/ui/status-dot'
import { topicQuery } from '@/features/topics/api'
import { formatNumber, plural } from '@/lib/format'
import type { Message } from './api'
import { useLiveTail, maxRows, type TailStatus } from './live-tail'
import { MessagePanel } from './message-panel'
import { MessageTable, idOf } from './message-table'
import { WhereField } from './where-field'

/** Search and partition live in the address, like in Browse. */
export function LiveTail({ clusterId, topic, onCopy }: { clusterId: string; topic: string; onCopy?: (m: Message) => void }) {
  const [params, setParams] = useSearchParams()
  const search = params.get('search') ?? ''
  const where = params.get('where') ?? ''
  const partition = params.get('partition') ?? ''
  const query = new URLSearchParams({ ...(partition && { partition }), ...(search && { search }), ...(where && { where }) })
  const [attempt, setAttempt] = useState(0)
  const tail = useLiveTail(clusterId, topic, `${query}`, attempt)
  const details = useQuery({ ...topicQuery(clusterId, topic), refetchInterval: false })
  const [draft, setDraft] = useState(search)
  const [whereDraft, setWhereDraft] = useState(where)
  const whereError = tail.status === 'failed' && tail.error?.field === 'where' ? tail.error.message : undefined
  const [selected, setSelected] = useState<string>()

  const change = (values: Record<string, string>) =>
    setParams((old) => {
      const next = new URLSearchParams(old)
      for (const [name, value] of Object.entries(values)) {
        if (value) next.set(name, value)
        else next.delete(name)
      }
      return next
    })
  const submit = (e: SubmitEvent) => {
    e.preventDefault()
    change({ search: draft.trim(), where: whereDraft.trim() })
  }

  const index = tail.messages.findIndex((m) => idOf(m) === selected)
  const current = tail.messages[index]
  const previous = tail.messages[index - 1]
  const next = tail.messages[index + 1]

  return (
    <>
      <form onSubmit={submit} className="mb-3 flex flex-wrap items-center gap-2">
        <Input
          data-page-search
          type="search"
          aria-label="Search messages"
          placeholder="Search in messages"
          maxLength={200}
          className="w-56"
          value={draft}
          onChange={(e) => setDraft(e.target.value)}
        />
        <WhereField
          value={whereDraft}
          onChange={setWhereDraft}
          error={whereDraft.trim() === where ? whereError : undefined}
        />
        <Select
          aria-label="Partition"
          className="w-auto"
          value={partition}
          onChange={(e) => change({ partition: e.target.value })}
        >
          <option value="">All partitions</option>
          {(details.data?.partitionList.map((p) => p.id) ?? (partition ? [Number(partition)] : [])).map((p) => (
            <option key={p} value={p}>
              Partition {p}
            </option>
          ))}
        </Select>
        {/* Enter only submits a form with two text fields if it has this button. */}
        <Button type="submit" variant="outline" disabled={draft.trim() === search && whereDraft.trim() === where}>
          Apply
        </Button>
        {tail.paused ? (
          <Button onClick={() => tail.dispatch({ type: 'resume' })}>Resume</Button>
        ) : (
          <Button variant="outline" onClick={() => tail.dispatch({ type: 'pause' })}>
            Pause
          </Button>
        )}
        <Button
          variant="ghost"
          disabled={tail.messages.length + tail.waiting.length === 0}
          onClick={() => {
            setSelected(undefined)
            tail.dispatch({ type: 'clear' })
          }}
        >
          Clear
        </Button>
      </form>

      {whereError ? null : tail.status === 'failed' ? (
        <EmptyState
          title="Live tail stopped"
          action={<Button onClick={() => setAttempt(attempt + 1)}>Start again</Button>}
        >
          {tail.error?.message}
        </EmptyState>
      ) : (
        <>
          <p role="status" className="mb-3 flex flex-wrap items-center gap-x-4 gap-y-1">
            <span className="flex items-center gap-2">
              <StatusDot tone={tone(tail.status, tail.paused)} />
              {describe(tail.status, tail.paused, tail.waiting.length, !!(search || where))}
            </span>
            {tail.skipped > 0 && (
              <span className="text-muted-foreground">
                Skipped about {plural(tail.skipped, 'message')} to keep up. Pause, or search, to see fewer.
              </span>
            )}
          </p>
          {tail.unavailable.length > 0 && (
            <p className="mb-3 max-w-[80ch] border-l-2 border-ring pl-3 leading-relaxed">
              {tail.unavailable.length === 1 ? 'Partition ' : 'Partitions '}
              {tail.unavailable.slice(0, 10).join(', ')} can't be read right now. Their new messages show up once
              they are back.
            </p>
          )}
          {tail.messages.length > 0 ? (
            <>
              <MessageTable
                messages={tail.messages}
                selected={index}
                onSelect={(m) => setSelected(idOf(m))}
                highlightNew
              />
              {tail.messages.length === maxRows && (
                <p className="mt-3 text-xs text-muted-foreground">
                  Shows the newest {formatNumber(maxRows)}. Use Browse to read older messages.
                </p>
              )}
            </>
          ) : (
            <p className="text-muted-foreground">
              {search || where
                ? 'New messages that match the search show up here as they arrive.'
                : 'New messages show up here as they arrive.'}
            </p>
          )}
        </>
      )}
      {current && (
        <MessagePanel
          clusterId={clusterId}
          topic={topic}
          message={current}
          onPrevious={previous && (() => setSelected(idOf(previous)))}
          onNext={next && (() => setSelected(idOf(next)))}
          onCopy={onCopy}
          onClose={() => setSelected(undefined)}
        />
      )}
    </>
  )
}

function tone(status: TailStatus, paused: boolean): Tone {
  if (status === 'connecting') return 'unknown'
  if (status === 'reconnecting' || paused) return 'warning'
  return 'good'
}

function describe(status: TailStatus, paused: boolean, waiting: number, searching: boolean) {
  if (status === 'connecting') return 'Connecting'
  if (status === 'reconnecting') return 'Connection lost. Reconnecting without missing messages.'
  if (paused) return waiting ? `Paused. ${plural(waiting, 'new message')} waiting.` : 'Paused'
  return searching ? 'Watching for new messages that match' : 'Watching for new messages'
}
