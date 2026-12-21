import { afterEach, expect, test, vi } from 'vitest'
import { api } from './api'

afterEach(() => vi.unstubAllGlobals())

const respond = (res: () => Promise<Response>) => vi.stubGlobal('fetch', vi.fn(res))

test('returns the body and calls the versioned path', async () => {
  respond(async () => Response.json({ status: 'ok' }))
  await expect(api('/health')).resolves.toEqual({ status: 'ok' })
  expect(fetch).toHaveBeenCalledWith('/api/v1/health', expect.objectContaining({ method: 'GET' }))
})

test('uses the message from the server', async () => {
  respond(async () => Response.json({ error: { code: 'not_found', message: 'No such topic.' } }, { status: 404 }))
  await expect(api('/x')).rejects.toMatchObject({ message: 'No such topic.', code: 'not_found', status: 404 })
})

test('explains a server that is down', async () => {
  respond(async () => Promise.reject(new TypeError('Failed to fetch')))
  await expect(api('/x')).rejects.toMatchObject({ code: 'unreachable' })
})

test('copes with a response that is not JSON', async () => {
  respond(async () => new Response('Bad gateway', { status: 502 }))
  await expect(api('/x')).rejects.toMatchObject({ code: 'unexpected_response', status: 502 })
})
