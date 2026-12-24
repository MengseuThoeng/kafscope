import { render, screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { MemoryRouter } from 'react-router'
import { afterEach, expect, test, vi } from 'vitest'
import { App } from '@/app'
import { cluster, message, messagePage, startServer, topicDetails } from '@/test-server'

afterEach(() => vi.unstubAllGlobals())

const api = 'GET /clusters/c1/topics/orders/messages'
const open = (path = '/c/c1/messages/orders') =>
  render(
    <MemoryRouter initialEntries={[path]}>
      <App />
    </MemoryRouter>,
  )

test('goes from the topic list to its messages', async () => {
  const user = userEvent.setup()
  startServer([cluster()], { [`${api}?`]: { body: messagePage([message(5, 'hello')]) } })
  open('/c/c1/messages')
  await user.click(await screen.findByRole('link', { name: 'orders' }))
  await screen.findByText('hello')
  screen.getByText('Showing 1 message. That is everything.')
})

test('loads more, and keeps looking after a pause', async () => {
  const user = userEvent.setup()
  startServer([cluster()], {
    [`${api}?search=x`]: { body: messagePage([message(9, 'x1')], { stopped: 'limit', next: 'A', scanned: 100 }) },
    [`${api}?search=x&cursor=A`]: { body: messagePage([], { stopped: 'scan_limit', next: 'B', scanned: 50000 }) },
    [`${api}?search=x&cursor=B`]: { body: messagePage([message(1, 'x2')], { scanned: 7 }) },
  })
  open('/c/c1/messages/orders?search=x')
  await user.click(await screen.findByRole('button', { name: 'Load more' }))
  await screen.findByText('Found 1 in 50,100 messages. Paused to go easy on the cluster.')
  await user.click(screen.getByRole('button', { name: 'Keep looking' }))
  await screen.findByText('Found 2 in 50,107 messages. That is everything.')
  screen.getByText('x1')
  screen.getByText('x2')
  expect(screen.queryByRole('button', { name: /Load more|Keep looking/ })).toBeNull()
})

test('changes where to start', async () => {
  const user = userEvent.setup()
  const partition = topicDetails().partitionList[0]!
  const requests = startServer([cluster()], {
    'GET /clusters/c1/topics/orders': { body: topicDetails({ partitionList: [partition, { ...partition, id: 1 }] }) },
    ...Object.fromEntries(
      ['', 'search=paid', 'partition=1&search=paid', 'from=offset&partition=1&offset=42&search=paid'].map((q) => [
        `${api}?${q}`,
        { body: messagePage([]) },
      ]),
    ),
  })
  const last = () => requests.findLast((r) => r.route.startsWith(api))!.route
  open()
  await screen.findByText('No messages here.')
  await user.keyboard('/paid{Enter}')
  await waitFor(() => expect(last()).toBe(`${api}?search=paid`))
  await user.selectOptions(screen.getByLabelText('Partition'), 'Partition 1')
  await waitFor(() => expect(last()).toBe(`${api}?partition=1&search=paid`))
  await user.selectOptions(screen.getByLabelText('Start from'), 'From an offset')
  await user.click(screen.getByRole('button', { name: 'Read' }))
  screen.getByText('Enter a whole number, 0 or more.')
  await user.type(screen.getByLabelText('Offset'), '42{Enter}')
  expect(screen.queryByText('Enter a whole number, 0 or more.')).toBeNull()
  await waitFor(() => expect(last()).toBe(`${api}?from=offset&partition=1&offset=42&search=paid`))
})

test('shows a message, moves to the next and loads long values in full', async () => {
  const user = userEvent.setup()
  const long = message(7, '{"start":')
  long.value!.truncated = true
  startServer([cluster()], {
    [`${api}?`]: {
      body: messagePage([
        message(8, '{"id":9007199254740993123}', {
          key: { base64: '/wA=', size: 2, truncated: false },
          headers: [{ key: 'source', value: { text: 'web', size: 3, truncated: false } }],
        }),
        long,
        message(6, '', { key: null, value: null }),
      ]),
    },
    [`${api}/0/7`]: { body: message(7, '{"start":"end"}') },
  })
  open()
  await screen.findByText('Binary, 2 B')
  await user.click(screen.getByRole('button', { name: 'Open message at partition 0, offset 8' }))
  const panel = within(screen.getByRole('dialog', { name: 'Message' }))
  panel.getByText('9007199254740993123')
  panel.getByText('/wA=')
  panel.getByText('web')
  await user.click(panel.getByRole('button', { name: 'Show original' }))
  panel.getByText('{"id":9007199254740993123}')

  await user.keyboard('j')
  await panel.findByText('"end"')
  await user.keyboard('j')
  panel.getByText('No value. In a compacted topic this deletes the key.')
  expect(panel.getByRole<HTMLButtonElement>('button', { name: 'Next message' }).disabled).toBe(true)
  await user.keyboard('{Escape}')
  expect(screen.queryByRole('dialog')).toBeNull()
})

test('stops reading', async () => {
  const user = userEvent.setup()
  startServer([cluster()])
  const server = fetch
  let aborted = false
  vi.stubGlobal('fetch', (url: string, init?: RequestInit) => {
    if (!url.includes('/messages?')) return server(url, init)
    return new Promise((_, reject) =>
      init!.signal!.addEventListener('abort', () => {
        aborted = true
        reject(new DOMException('', 'AbortError'))
      }),
    )
  })
  open()
  await user.click(await screen.findByRole('button', { name: 'Stop' }))
  await screen.findByText('Stopped. Nothing was read.')
  expect(aborted).toBe(true)
  screen.getByRole('button', { name: 'Read' })
})

test('warns about partitions that are offline and explains errors', async () => {
  startServer([cluster()], { [`${api}?`]: { body: messagePage([message(1, 'a')], { unavailable: [2, 5] }) } })
  const { unmount } = open()
  await screen.findByText(/Partitions 2, 5 can't be read right now/)
  unmount()
  startServer([cluster()], {
    [`${api}?`]: { status: 404, body: { error: { code: 'topic_not_found', message: 'It does not exist.' } } },
  })
  open()
  await screen.findByText('It does not exist.')
})
