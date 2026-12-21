/** An error whose message can be shown to the user as it is. */
export class ApiError extends Error {
  readonly code: string
  readonly status: number

  constructor(message: string, code: string, status: number) {
    super(message)
    this.name = 'ApiError'
    this.code = code
    this.status = status
  }
}

export async function api<T>(path: string, init?: RequestInit): Promise<T> {
  let res: Response
  try {
    res = await fetch(`/api/v1${path}`, init)
  } catch (err) {
    if (init?.signal?.aborted) throw err
    throw new ApiError("Can't reach the Kafscope server. Check that it is running.", 'unreachable', 0)
  }

  const body = await res.json().catch(() => null)
  if (!res.ok || body === null) {
    throw new ApiError(
      body?.error?.message ?? `The Kafscope server sent an unexpected response (${res.status}).`,
      body?.error?.code ?? 'unexpected_response',
      res.status,
    )
  }
  return body as T
}
