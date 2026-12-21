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

interface Options {
  method?: 'GET' | 'POST' | 'PUT' | 'PATCH' | 'DELETE'
  /** Sent as JSON. */
  body?: unknown
  signal?: AbortSignal
}

export async function api<T>(path: string, { method = 'GET', body, signal }: Options = {}): Promise<T> {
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
  if (res.status === 204) return undefined as T

  const data = await res.json().catch(() => null)
  if (!res.ok || data === null) {
    throw new ApiError(
      data?.error?.message ?? `The Kafscope server sent an unexpected response (${res.status}).`,
      data?.error?.code ?? 'unexpected_response',
      res.status,
      data?.error?.field,
    )
  }
  return data as T
}
