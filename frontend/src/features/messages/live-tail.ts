import { useEffect, useReducer } from 'react'
import { ApiError } from '@/lib/api'
import { readEvents } from '@/lib/sse'
import type { Message } from './api'

/** The most messages kept on screen, and kept waiting while paused. */
export const maxRows = 1000

export type TailStatus = 'connecting' | 'live' | 'reconnecting' | 'failed'

interface State {
  status: TailStatus
  error?: ApiError
  /** Newest first. */
  messages: Message[]
  /** Arrived while paused, newest first. */
  waiting: Message[]
  paused: boolean
  /** Left out by the server to keep up, or dropped here past maxRows. */
  skipped: number
  unavailable: number[]
}

type Action =
  | { type: 'status'; status: TailStatus; error?: ApiError; unavailable?: number[] }
  | { type: 'messages'; messages: Message[]; skipped: number }
  | { type: 'pause' | 'resume' | 'clear' | 'restart' }

const initial: State = { status: 'connecting', messages: [], waiting: [], paused: false, skipped: 0, unavailable: [] }

/**
 * Adds messages by time, newest first, and counts what no longer fits. Brokers
 * answer separately, so a message can arrive after a newer one.
 */
function add(list: Message[], newer: Message[]) {
  const all = [...newer, ...list].sort((a, b) => b.timestamp - a.timestamp)
  return { list: all.slice(0, maxRows), dropped: Math.max(0, all.length - maxRows) }
}

function reducer(s: State, a: Action): State {
  switch (a.type) {
    case 'status':
      return { ...s, status: a.status, error: a.error, unavailable: a.unavailable ?? s.unavailable }
    case 'messages': {
      const { list, dropped } = add(s.paused ? s.waiting : s.messages, a.messages)
      const skipped = s.skipped + a.skipped + dropped
      return s.paused ? { ...s, waiting: list, skipped } : { ...s, messages: list, skipped }
    }
    case 'pause':
      return { ...s, paused: true }
    case 'resume': {
      const { list } = add(s.messages, s.waiting)
      return { ...s, paused: false, messages: list, waiting: [] }
    }
    case 'clear':
      return { ...s, messages: [], waiting: [], skipped: 0 }
    case 'restart':
      return { ...initial, paused: s.paused }
  }
}

const sleep = (ms: number, signal: AbortSignal) =>
  new Promise<void>((resolve) => {
    const timer = setTimeout(resolve, ms)
    signal.addEventListener('abort', () => {
      clearTimeout(timer)
      resolve()
    })
  })

/**
 * Follows new messages. `query` holds the search and partition. It reconnects
 * by itself after a lost connection, and continues where it left off.
 */
export function useLiveTail(cluster: string, topic: string, query: string, attempt: number) {
  const [state, dispatch] = useReducer(reducer, initial)

  useEffect(() => {
    const abort = new AbortController()
    const { signal } = abort
    const path = `/clusters/${encodeURIComponent(cluster)}/topics/${encodeURIComponent(topic)}/messages/live?${query}`
    dispatch({ type: 'restart' })

    void (async () => {
      let lastId: string | undefined
      for (let retry = 0; !signal.aborted; retry++) {
        let failed: ApiError | undefined
        try {
          await readEvents(path, {
            signal,
            lastEventId: lastId,
            onEvent: (e) => {
              lastId = e.id ?? lastId
              const data = JSON.parse(e.data)
              if (e.name === 'ready' || e.name === 'status') {
                retry = 0
                dispatch({ type: 'status', status: 'live', unavailable: data.unavailable })
              } else if (e.name === 'messages') {
                dispatch({ type: 'messages', messages: data.messages, skipped: data.skipped })
              } else if (e.name === 'error') {
                failed = new ApiError(data.error.message, data.error.code, 0)
                return false
              }
            },
          })
        } catch (err) {
          if (signal.aborted) return
          // A refusal stays a refusal. A lost server may come back.
          if (err instanceof ApiError && err.status !== 0 && err.status < 500) failed = err
        }
        if (failed) {
          dispatch({ type: 'status', status: 'failed', error: failed })
          return
        }
        if (signal.aborted) return
        dispatch({ type: 'status', status: 'reconnecting' })
        await sleep(Math.min(1000 * 2 ** retry, 10_000), signal)
      }
    })()
    return () => abort.abort()
  }, [cluster, topic, query, attempt])

  return { ...state, dispatch }
}
