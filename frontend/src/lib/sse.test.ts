import { afterEach, expect, test, vi } from 'vitest'
import { readEvents, type ServerEvent } from './sse'

afterEach(() => vi.unstubAllGlobals())

test('reads events split anywhere, and skips comments', async () => {
  const chunks = ['id: 1\r\nevent: a\ndata: {"x"', ':1}\n\n: ping\n\nevent: b\n', 'data: x\ndata: y\n\n']
  const encoder = new TextEncoder()
  const body = new ReadableStream({
    start(c) {
      chunks.forEach((chunk) => c.enqueue(encoder.encode(chunk)))
      c.close()
    },
  })
  vi.stubGlobal('fetch', async () => new Response(body))
  const events: ServerEvent[] = []
  await readEvents('/s', { signal: new AbortController().signal, onEvent: (e) => void events.push(e) })
  expect(events).toEqual([
    { id: '1', name: 'a', data: '{"x":1}' },
    { name: 'b', data: 'x\ny' },
  ])
})

test('sends the last ID and reports refusals', async () => {
  const fetch = vi.fn(async () => Response.json({ error: { code: 'too_many_tails', message: 'Close some.' } }, { status: 429 }))
  vi.stubGlobal('fetch', fetch)
  const reading = readEvents('/s', { signal: new AbortController().signal, lastEventId: 'abc', onEvent: () => {} })
  await expect(reading).rejects.toMatchObject({ code: 'too_many_tails', message: 'Close some.' })
  expect(fetch.mock.calls[0]).toMatchObject(['/api/v1/s', { headers: { 'Last-Event-ID': 'abc' } }])
})

test('stops when asked', async () => {
  let cancelled = false
  const body = new ReadableStream({
    start: (c) => c.enqueue(new TextEncoder().encode('event: a\ndata: 1\n\n')),
    cancel: () => void (cancelled = true),
  })
  vi.stubGlobal('fetch', async () => new Response(body))
  await readEvents('/s', { signal: new AbortController().signal, onEvent: () => false })
  expect(cancelled).toBe(true)
})
