import { act, render, screen, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { MemoryRouter } from 'react-router'
import { afterEach, expect, test, vi } from 'vitest'
import { App } from '@/app'
import { cluster, message, startServer } from '@/test-server'
import type { Message } from './api'

afterEach(() => {
  vi.unstubAllGlobals()
  vi.useRealTimers()
})

/** A server whose live streams the test controls. */
function startStreams() {
  startServer([cluster()])
  const api = fetch
  const streams: { url: string; lastId?: string; send: (text: string) => void; end: () => void }[] = []
  vi.stubGlobal('fetch', (url: string, init?: RequestInit) => {
    if (!url.includes('/messages/live')) return api(url, init)
    let controller!: ReadableStreamDefaultController<Uint8Array>
    const body = new ReadableStream<Uint8Array>({ start: (c) => void (controller = c) })
    const encoder = new TextEncoder()
    streams.push({
      url,
      lastId: (init!.headers as Record<string, string>)['Last-Event-ID'],
      send: (text) => controller.enqueue(encoder.encode(text)),
      end: () => controller.close(),
    })
    init?.signal?.addEventListener('abort', () => controller.error(new DOMException('', 'AbortError')))
    return Promise.resolve(new Response(body, { headers: { 'Content-Type': 'text/event-stream' } }))
  })
  const send = (name: string, data: unknown, id = '') =>
    act(() => streams.at(-1)!.send(`${id && `id: ${id}\n`}event: ${name}\ndata: ${JSON.stringify(data)}\n\n`))
  const messages = (list: Message[], skipped = 0, id = 'c') => send('messages', { messages: list, skipped }, id)
  return { streams, send, messages }
}

const open = (path = '/c/c1/messages/orders?mode=live') =>
  render(
    <MemoryRouter initialEntries={[path]}>
      <App />
    </MemoryRouter>,
  )

test('shows new messages on top, and holds them while paused', async () => {
  const user = userEvent.setup()
  const { send, messages } = startStreams()
  open()
  await screen.findByText('Connecting')
  await send('ready', { unavailable: [] })
  await screen.findByText('Watching for new messages')
  await messages([message(1, 'first'), message(2, 'second')])
  const values = () => screen.getAllByRole('row').slice(1).map((r) => within(r).getAllByRole('cell')[4]!.textContent)
  expect(values()).toEqual(['second', 'first'])
  // A late message from another broker goes where its time puts it.
  await messages([message(0, 'late', { partition: 1, timestamp: message(1, '').timestamp + 0.5 })])
  expect(values()).toEqual(['second', 'late', 'first'])

  await user.click(screen.getByRole('button', { name: 'Pause' }))
  await messages([message(3, 'third')])
  screen.getByText('Paused. 1 new message waiting.')
  expect(screen.queryByText('third')).toBeNull()
  await user.click(screen.getByRole('button', { name: 'Resume' }))
  screen.getByText('third')

  await messages([], 1234)
  screen.getByText(/Skipped about 1,234 messages to keep up/)
  await user.click(screen.getByRole('button', { name: 'Clear' }))
  screen.getByText('New messages show up here as they arrive.')
})

test('reconnects where it left off', async () => {
  const { streams, send, messages } = startStreams()
  open()
  await screen.findByText('Connecting')
  await send('ready', { unavailable: [3] }, 'a')
  await screen.findByText(/Partition 3 can't be read right now/)
  await messages([message(1, 'one')], 0, 'b')
  vi.useFakeTimers({ shouldAdvanceTime: true })
  await act(async () => streams[0]!.end())
  await screen.findByText('Connection lost. Reconnecting without missing messages.')
  await act(() => vi.advanceTimersByTimeAsync(1100))
  expect(streams).toHaveLength(2)
  expect(streams[1]!.lastId).toBe('b')
  await send('ready', { unavailable: [] })
  await screen.findByText('Watching for new messages')
  screen.getByText('one')
})

test('stops on errors and restarts with new filters', async () => {
  const user = userEvent.setup()
  const { streams, send } = startStreams()
  open()
  await screen.findByText('Connecting')
  await send('error', { error: { code: 'topic_not_found', message: 'The topic orders was deleted.' } })
  await screen.findByText('The topic orders was deleted.')
  await user.click(screen.getByRole('button', { name: 'Start again' }))
  await screen.findByText('Connecting')
  await user.keyboard('/paid{Enter}')
  await screen.findByText('Connecting')
  expect(streams.at(-1)!.url).toBe('/api/v1/clusters/c1/topics/orders/messages/live?search=paid')
  expect(streams).toHaveLength(3)
})

test('watches for messages by field, applied with Enter', async () => {
  const user = userEvent.setup()
  const { streams, send } = startStreams()
  open()
  await screen.findByText('Connecting')
  await send('ready', { unavailable: [] })
  await user.type(screen.getByLabelText('Where'), 'status = paid{Enter}')
  await vi.waitFor(() => expect(streams.at(-1)!.url).toContain('where=status+%3D+paid'))
  await send('ready', { unavailable: [] })
  await screen.findByText('New messages that match the search show up here as they arrive.')
})
