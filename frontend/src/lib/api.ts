/** An error whose message can be shown to the user as it is. */
export class ApiError extends Error {
  readonly code: string
  readonly status: number
  /** The input that caused the error, such as `sasl.password`. */
  readonly field?: string

  constructor(message: string, code: string, status: number, field?: string) {
    super(message)
    this.name = 'ApiError'
    this.code = code
    this.status = status
    this.field = field
  }
}

const signedOut = new Set<() => void>()

/** Runs `f` when the server says that the session ended. Returns how to stop that. */
export function onSignedOut(f: () => void) {
  signedOut.add(f)
  return () => void signedOut.delete(f)
}

interface Options {
  method?: 'GET' | 'POST' | 'PUT' | 'PATCH' | 'DELETE'
  /** Sent as JSON. */
  body?: unknown
  signal?: AbortSignal
}

/** Returns any successful response as it is, for what is not JSON. */
export async function request(path: string, { method = 'GET', body, signal }: Options = {}): Promise<Response> {
  let res: Response
  try {
    res = await fetch(`/api/v1${path}`, {
      method,
      signal,
      ...(body !== undefined && { body: JSON.stringify(body), headers: { 'Content-Type': 'application/json' } }),
    })
  } catch (err) {
    if (signal?.aborted) throw err
    throw new ApiError("Can't reach the Kafscope server. Check that it is running.", 'unreachable', 0)
  }
  if (!res.ok) throw toError(res, await res.json().catch(() => null))
  return res
}

/** `data` is the body of a failed response, or null if it was not JSON. */
export function toError(res: Response, data: { error?: { message: string; code: string; field?: string } } | null) {
  if (data?.error?.code === 'signed_out') signedOut.forEach((f) => f())
  return new ApiError(
    data?.error?.message ?? `The Kafscope server sent an unexpected response (${res.status}).`,
    data?.error?.code ?? 'unexpected_response',
    res.status,
    data?.error?.field,
  )
}

export async function api<T>(path: string, options?: Options): Promise<T> {
  const res = await request(path, options)
  if (res.status === 204) return undefined as T
  const data = await res.json().catch(() => null)
  if (data === null) throw toError(res, null)
  return data as T
}
