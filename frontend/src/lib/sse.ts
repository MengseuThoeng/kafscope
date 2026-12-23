import { ApiError } from './api'

export interface ServerEvent {
  id?: string
  name: string
  data: string
}

interface Options {
  signal: AbortSignal
  /** Continues a stream after a lost connection. */
  lastEventId?: string
  /** Return false to stop reading. */
  onEvent: (e: ServerEvent) => boolean | void
}

/**
 * Reads a Server-Sent Events stream until it ends. Throws an ApiError if the
 * server refuses it. Unlike EventSource, it leaves reconnecting to the caller.
 */
export async function readEvents(path: string, { signal, lastEventId, onEvent }: Options) {
  let res: Response
  try {
    res = await fetch(`/api/v1${path}`, {
      signal,
      headers: { Accept: 'text/event-stream', ...(lastEventId && { 'Last-Event-ID': lastEventId }) },
    })
  } catch (err) {
    if (signal.aborted) throw err
    throw new ApiError("Can't reach the Kafscope server. Check that it is running.", 'unreachable', 0)
  }
  if (!res.ok || !res.body) {
    const data = await res.json().catch(() => null)
    throw new ApiError(
      data?.error?.message ?? `The Kafscope server sent an unexpected response (${res.status}).`,
      data?.error?.code ?? 'unexpected_response',
      res.status,
      data?.error?.field,
    )
  }

  const reader = res.body.pipeThrough(new TextDecoderStream()).getReader()
  let buffer = ''
  let event: Partial<ServerEvent> = {}
  for (;;) {
    const { done, value } = await reader.read()
    if (done) return
    buffer += value
    const lines = buffer.split(/\r?\n/)
    buffer = lines.pop()!
    for (const line of lines) {
      if (line === '') {
        if (event.name && event.data !== undefined && onEvent(event as ServerEvent) === false) {
          await reader.cancel()
          return
        }
        event = {}
        continue
      }
      const at = line.indexOf(':')
      if (at === 0) continue // a comment, such as a heartbeat
      const field = at < 0 ? line : line.slice(0, at)
      const text = at < 0 ? '' : line.slice(at + 1).replace(/^ /, '')
      if (field === 'id') event.id = text
      if (field === 'event') event.name = text
      if (field === 'data') event.data = event.data === undefined ? text : `${event.data}\n${text}`
    }
  }
}
