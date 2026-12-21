import { useInfiniteQuery, useQuery, useQueryClient } from '@tanstack/react-query'
import { useState } from 'react'
import { Link, useParams, useSearchParams } from 'react-router'
import { QueryError } from '@/components/query-error'
import { Button } from '@/components/ui/button'
import { Table } from '@/components/ui/table'
import { ClusterPage } from '@/features/clusters/cluster-page'
import { clusterPath } from '@/features/clusters/current-cluster'
import { topicQuery } from '@/features/topics/api'
import { formatNumber, formatTime, plural } from '@/lib/format'
import { cn } from '@/lib/utils'
import { messagesQuery, type Message, type MessagePage } from './api'
import { BrowseForm, readDraft, toParams } from './browse-form'
import { DataPreview } from './data-view'
import { MessagePanel } from './message-panel'

export function TopicMessagesPage() {
  const { topic = '' } = useParams()
  return (
    <ClusterPage
      title={topic}
      parent={{ label: 'Messages', page: 'messages' }}
      actions={(cluster) => (
        <Button asChild variant="outline">
          <Link to={clusterPath(cluster.id, `topics/${encodeURIComponent(topic)}`)}>Topic details</Link>
        </Button>
      )}
    >
      {(cluster) => <Browser key={`${cluster.id}/${topic}`} clusterId={cluster.id} topic={topic} />}
    </ClusterPage>
  )
}

const idOf = (m: Message) => `${m.partition}/${m.offset}`

function Browser({ clusterId, topic }: { clusterId: string; topic: string }) {
  const client = useQueryClient()
  const [params, setParams] = useSearchParams()
  const query = toParams(readDraft(params))
  const options = messagesQuery(clusterId, topic, query ?? '')
  const read = useInfiniteQuery({ ...options, enabled: query !== null })
  const details = useQuery({ ...topicQuery(clusterId, topic), refetchInterval: false })
  const [selected, setSelected] = useState<string>()

  const messages = read.data?.pages.flatMap((p) => p.messages) ?? []
  const index = messages.findIndex((m) => idOf(m) === selected)
  const current = messages[index]
  const previous = messages[index - 1]
  const next = messages[index + 1]

  const start = (wanted: string) => {
    setSelected(undefined)
    // The same question again means: read again.
    if (wanted === query) void client.resetQueries({ queryKey: options.queryKey })
    else setParams(wanted)
  }

  return (
    <>
      <BrowseForm
        params={params}
        partitions={details.data?.partitionList.map((p) => p.id) ?? null}
        reading={read.isFetching}
        onRead={start}
        onStop={() => void client.cancelQueries({ queryKey: options.queryKey })}
      />
      {read.isError && !read.data ? (
        <QueryError title="Can't read messages" query={read} />
      ) : !read.data ? (
        <p role="status" className="py-2 text-muted-foreground">
          {read.isFetching ? 'Reading messages' : query === null ? 'Enter where to start.' : 'Stopped. Nothing was read.'}
        </p>
      ) : (
        <>
          <Unavailable pages={read.data.pages} />
          {messages.length > 0 && (
            <MessageTable messages={messages} selected={index} onSelect={(m) => setSelected(idOf(m))} />
          )}
          <div className="mt-4 flex flex-wrap items-center gap-x-4 gap-y-2">
            <p role="status" className="text-muted-foreground">
              {read.isFetching
                ? 'Reading messages'
                : summary(read.data.pages, messages.length, new URLSearchParams(query ?? '').has('search'))}
            </p>
            {read.hasNextPage && !read.isFetching && (
              <Button variant="outline" onClick={() => void read.fetchNextPage()}>
                {read.data.pages.at(-1)!.stopped === 'limit' ? 'Load more' : 'Keep looking'}
              </Button>
            )}
          </div>
          {read.isError && !read.isFetching && (
            <p role="alert" className="mt-2 text-destructive">
              {read.error.message}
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
          onClose={() => setSelected(undefined)}
        />
      )}
    </>
  )
}

/** Says what was found, and why reading stopped. */
function summary(pages: MessagePage[], found: number, searching: boolean) {
  const { stopped } = pages.at(-1)!
  const scanned = pages.reduce((sum, p) => sum + p.scanned, 0)
  const result = searching
    ? `Found ${formatNumber(found)} in ${plural(scanned, 'message')}.`
    : found === 0
      ? 'No messages here.'
      : `Showing ${plural(found, 'message')}.`
  switch (stopped) {
    case 'end':
      return found || searching ? `${result} That is everything.` : result
    case 'scan_limit':
      return `${result} Paused to go easy on the cluster.`
    case 'timeout':
      return `${result} Paused after 15 seconds.`
    default:
      return result
  }
}

function Unavailable({ pages }: { pages: MessagePage[] }) {
  const { unavailable } = pages.at(-1)!
  if (unavailable.length === 0) return null
  return (
    <p className="mb-3 max-w-[80ch] border-l-2 border-ring pl-3 leading-relaxed">
      {unavailable.length === 1 ? 'Partition ' : 'Partitions '}
      {unavailable.slice(0, 10).join(', ')}
      {unavailable.length > 10 && ` and ${formatNumber(unavailable.length - 10)} more`} can't be read right now, so
      messages may be missing here.
    </p>
  )
}

interface TableProps {
  messages: Message[]
  selected: number
  onSelect: (m: Message) => void
}

function MessageTable({ messages, selected, onSelect }: TableProps) {
  return (
    <Table className="min-w-3xl table-fixed [&_td]:py-1.5">
      <thead>
        <tr>
          <th scope="col" className="w-49">
            Time
          </th>
          <th scope="col" className="w-20 text-right">
            Partition
          </th>
          <th scope="col" className="w-24 text-right">
            Offset
          </th>
          <th scope="col" className="w-1/6">
            Key
          </th>
          <th scope="col">Value</th>
        </tr>
      </thead>
      <tbody>
        {messages.map((m, i) => (
          <tr
            key={idOf(m)}
            className={cn('cursor-pointer', i === selected && 'bg-accent hover:bg-accent')}
            onClick={() => onSelect(m)}
          >
            <td className="whitespace-nowrap">
              {/* The button makes the row work with the keyboard. */}
              <button
                type="button"
                aria-label={`Open message at partition ${m.partition}, offset ${m.offset}`}
                aria-pressed={i === selected}
                className="tabular-nums"
              >
                {formatTime(m.timestamp)}
              </button>
            </td>
            <td className="text-right tabular-nums">{m.partition}</td>
            <td className="text-right font-mono text-[13px]">{m.offset}</td>
            <td className="truncate">
              <DataPreview data={m.key} />
            </td>
            <td className="truncate">
              <DataPreview data={m.value} />
            </td>
          </tr>
        ))}
      </tbody>
    </Table>
  )
}
