import { useInfiniteQuery, useQuery, useQueryClient } from '@tanstack/react-query'
import { useState } from 'react'
import { Link, useParams, useSearchParams } from 'react-router'
import { QueryError } from '@/components/query-error'
import { Tab, Tabs } from '@/components/tabs'
import { Button } from '@/components/ui/button'
import { useCanChange } from '@/features/auth/api'
import type { Cluster } from '@/features/clusters/api'
import { ClusterPage } from '@/features/clusters/cluster-page'
import { clusterPath } from '@/features/clusters/current-cluster'
import { topicQuery } from '@/features/topics/api'
import { ApiError } from '@/lib/api'
import { formatNumber, plural } from '@/lib/format'
import { messagesQuery, type Message, type MessagePage } from './api'
import { BrowseForm, readDraft, toParams } from './browse-form'
import { ExportDialog } from './export-dialog'
import { LiveTail } from './live-view'
import { MessagePanel } from './message-panel'
import { MessageTable, idOf } from './message-table'
import { ResendDialog, isDeadLetterTopic } from './resend-dialog'
import { SendMessageButton, SendMessageDialog } from './send-message'

export function TopicMessagesPage() {
  const { topic = '' } = useParams()
  return (
    <ClusterPage
      title={topic}
      parent={{ label: 'Messages', page: 'messages' }}
      actions={(cluster) => (
        <>
          <Button asChild variant="outline">
            <Link to={clusterPath(cluster.id, `topics/${encodeURIComponent(topic)}`)}>Topic details</Link>
          </Button>
          <SendMessageButton cluster={cluster} topic={topic} />
        </>
      )}
    >
      {(cluster) => <Messages key={`${cluster.id}/${topic}`} cluster={cluster} topic={topic} />}
    </ClusterPage>
  )
}

function Messages({ cluster, topic }: { cluster: Cluster; topic: string }) {
  const [params] = useSearchParams()
  const live = params.get('mode') === 'live'
  const details = useQuery({ ...topicQuery(cluster.id, topic), refetchInterval: false })
  // Kept here, not in the panel: a busy live view drops old messages, which closes their panel.
  const [copied, setCopied] = useState<Message>()
  const canChange = useCanChange(cluster)
  const writable = canChange && details.data && !details.data.internal
  const view = { clusterId: cluster.id, topic, onCopy: writable ? setCopied : undefined }
  return (
    <>
      <Tabs label="Messages">
        <Tab to="?" label="Browse" active={!live} />
        <Tab to="?mode=live" label="Live" active={live} />
      </Tabs>
      {live ? <LiveTail {...view} /> : <Browser {...view} />}
      {copied && details.data && (
        <SendMessageDialog
          clusterId={cluster.id}
          topic={topic}
          partitions={details.data.partitionList.map((p) => p.id)}
          from={copied}
          onClose={() => setCopied(undefined)}
        />
      )}
    </>
  )
}

/** The most that the server sends back at once. */
const maxResend = 1000

interface BrowserProps {
  clusterId: string
  topic: string
  onCopy?: (message: Message) => void
}

function Browser({ clusterId, topic, onCopy }: BrowserProps) {
  const client = useQueryClient()
  const [params, setParams] = useSearchParams()
  const query = toParams(readDraft(params))
  const options = messagesQuery(clusterId, topic, query ?? '')
  const read = useInfiniteQuery({ ...options, enabled: query !== null })
  const details = useQuery({ ...topicQuery(clusterId, topic), refetchInterval: false })
  const [selected, setSelected] = useState<string>()
  const [exporting, setExporting] = useState(false)
  const [checked, setChecked] = useState<ReadonlySet<string>>(new Set())
  const [sent, setSent] = useState<ReadonlySet<string>>(new Set())
  /** The messages in the dialog. They stay the same while it is open. */
  const [resending, setResending] = useState<Message[]>()
  const whereError = read.error instanceof ApiError && read.error.field === 'where' ? read.error.message : undefined

  const messages = read.data?.pages.flatMap((p) => p.messages) ?? []
  const index = messages.findIndex((m) => idOf(m) === selected)
  const current = messages[index]
  const previous = messages[index - 1]
  const next = messages[index + 1]

  // onCopy is only there if Kafscope can write.
  const canResend = !!onCopy && (isDeadLetterTopic(topic) || messages.some((m) => m.failure))
  const picked = canResend ? messages.filter((m) => checked.has(idOf(m))) : []

  const start = (wanted: string) => {
    setSelected(undefined)
    setChecked(new Set())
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
        whereError={whereError}
        onRead={start}
        onStop={() => void client.cancelQueries({ queryKey: options.queryKey })}
        onExport={query === null || whereError ? undefined : () => setExporting(true)}
      />
      {exporting && query !== null && (
        <ExportDialog clusterId={clusterId} topic={topic} query={query} onClose={() => setExporting(false)} />
      )}
      {whereError ? null : read.isError && !read.data ? (
        <QueryError title="Can't read messages" query={read} />
      ) : !read.data ? (
        <p role="status" className="py-2 text-muted-foreground">
          {read.isFetching ? 'Reading messages' : query === null ? 'Enter where to start.' : 'Stopped. Nothing was read.'}
        </p>
      ) : (
        <>
          <Unavailable pages={read.data.pages} />
          {messages.length > 0 && (
            <>
              {canResend && (
                <div className="mb-2 flex min-h-8 flex-wrap items-center gap-x-3 gap-y-2">
                  {picked.length === 0 ? (
                    <p className="text-muted-foreground">Select messages to send them back to their topic.</p>
                  ) : (
                    <>
                      <p role="status">{plural(picked.length, 'message')} selected</p>
                      <Button disabled={picked.length > maxResend} onClick={() => setResending(picked)}>
                        Send back
                      </Button>
                      <Button variant="ghost" onClick={() => setChecked(new Set())}>
                        Clear
                      </Button>
                      {picked.length > maxResend && (
                        <p className="text-destructive">Select at most {formatNumber(maxResend)}.</p>
                      )}
                    </>
                  )}
                </div>
              )}
              <MessageTable
                messages={messages}
                selected={index}
                onSelect={(m) => setSelected(idOf(m))}
                checked={canResend ? { ids: checked, sent, onChange: setChecked } : undefined}
              />
            </>
          )}
          <div className="mt-4 flex flex-wrap items-center gap-x-4 gap-y-2">
            <p role="status" className="text-muted-foreground">
              {read.isFetching
                ? 'Reading messages'
                : summary(read.data.pages, messages.length, /(^|&)(search|where)=/.test(query ?? ''))}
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
      {resending && (
        <ResendDialog
          clusterId={clusterId}
          topic={topic}
          messages={resending}
          onSent={(ids) => {
            setSent(new Set([...sent, ...ids]))
            // What was not sent stays selected.
            setChecked(new Set([...checked].filter((id) => !ids.includes(id))))
          }}
          onClose={() => setResending(undefined)}
        />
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
