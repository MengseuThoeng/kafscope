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

test('searches by field, and explains mistakes next to it', async () => {
  const user = userEvent.setup()
  const bad = { error: { code: 'invalid_input', field: 'where', message: 'Enter a value to compare with.' } }
  const requests = startServer([cluster()], {
    [`${api}?`]: { body: messagePage([message(1, 'a')]) },
    [`${api}?where=status+%3D`]: { status: 400, body: bad },
    [`${api}?where=status+%3D+paid`]: { body: messagePage([message(2, 'b')], { scanned: 40 }) },
  })
  open()
  await user.click(await screen.findByRole('button', { name: 'How to search by field' }))
  await user.click(screen.getByRole('button', { name: 'status = paid' }))
  const where = screen.getByLabelText<HTMLInputElement>('Where')
  expect(where.value).toBe('status = paid')
  await user.clear(where)
  await user.type(where, 'status ={Enter}')
  await screen.findByText(bad.error.message)
  expect(where.getAttribute('aria-invalid')).toBe('true')
  expect(screen.queryByRole('button', { name: 'Export' })).toBeNull()
  await user.type(where, ' paid')
  expect(screen.queryByText(bad.error.message)).toBeNull()
  await user.keyboard('{Enter}')
  await screen.findByText('Found 1 in 40 messages. That is everything.')
  expect(requests.some((r) => r.route === `${api}?where=status+%3D+paid`)).toBe(true)
})

test('exports what Browse shows, and says why it stopped', async () => {
  const user = userEvent.setup()
  startServer([cluster({ name: 'Prod' })], { [`${api}?where=a+%3D+1`]: { body: messagePage([message(1, 'a')]) } })
  const server = fetch
  const urls: string[] = []
  vi.stubGlobal('fetch', async (url: string, init?: RequestInit) => {
    if (!url.includes('/export?')) return server(url, init)
    urls.push(url)
    if (urls.length === 1) {
      return Response.json({ error: { code: 'invalid_input', field: 'limit', message: 'Too large together.' } }, { status: 400 })
    }
    return new Response('x', {
      headers: {
        'Content-Disposition': 'attachment; filename="orders.csv"',
        'Kafscope-Messages': '12',
        'Kafscope-Scanned': '50000',
        'Kafscope-Stopped': 'scan_limit',
        'Kafscope-Unavailable': '1',
      },
    })
  })
  const saved: string[] = []
  URL.createObjectURL = () => 'blob:x'
  URL.revokeObjectURL = () => {}
  const click = vi.spyOn(HTMLAnchorElement.prototype, 'click').mockImplementation(function (this: HTMLAnchorElement) {
    saved.push(this.download)
  })
  open('/c/c1/messages/orders?where=a+%3D+1')
  await user.click(await screen.findByRole('button', { name: 'Export' }))
  const dialog = within(screen.getByRole('dialog'))
  dialog.getByText('Prod')
  dialog.getByText(/newest first, where a = 1/)
  await user.selectOptions(dialog.getByLabelText('Format'), 'csv')
  await user.click(dialog.getByRole('button', { name: 'Export' }))
  await dialog.findByText('Too large together.')
  expect(saved).toEqual([])
  await user.click(dialog.getByRole('button', { name: 'Export' }))
  await dialog.findByText(/Exported 12 messages. It stopped after searching 50,000, .* 1 offline partition could not be read/)
  expect(saved).toEqual(['orders.csv'])
  expect(urls[1]).toMatch(/where=a\+%3D\+1&format=csv&limit=1000$/)
  click.mockRestore()
})

test('shows data that has a schema as JSON, but copies the original', async () => {
  const user = userEvent.setup()
  const value = { base64: 'AAAAAAEIcGFpZA==', size: 10, truncated: false }
  const decoded = { schemaId: 1, type: 'avro' as const, text: '{"status":"paid"}', truncated: false }
  startServer([cluster({ schemaRegistry: { url: 'http://sr', username: '', hasPassword: false } })], {
    [`${api}?`]: {
      body: messagePage([
        message(2, '', { value: { ...value, decoded } }),
        message(1, '', { value: { ...value, decoded: { schemaId: 9, truncated: false, problem: 'Schema 9 is not in the Schema Registry.' } } }),
      ]),
    },
  })
  open()
  await screen.findByText('{"status":"paid"}')
  screen.getByText('Some messages could not be decoded. Schema 9 is not in the Schema Registry.')
  await user.click(screen.getByRole('button', { name: 'Open message at partition 0, offset 2' }))
  const panel = within(screen.getByRole('dialog', { name: 'Message' }))
  panel.getByText('10 B, Avro with schema 1')
  panel.getByText('"paid"')
  await user.click(panel.getByRole('button', { name: 'Show original' }))
  panel.getByText('AAAAAAEIcGFpZA==')
  await user.click(panel.getByRole('button', { name: 'Decode' }))
  await user.keyboard('j')
  panel.getByText('Schema 9 is not in the Schema Registry.')
  await user.keyboard('k')
  await user.click(panel.getByRole('button', { name: 'Copy to new message' }))
  await screen.findByDisplayValue('AAAAAAEIcGFpZA==')
})

test('suggests a Schema Registry for data that looks like it needs one', async () => {
  const user = userEvent.setup()
  startServer([cluster()], {
    [`${api}?`]: { body: messagePage([message(1, '', { value: { base64: 'AAAAAAEIcGFpZA==', size: 10, truncated: false } })]) },
  })
  open()
  await user.click(await screen.findByRole('button', { name: /^Open message/ }))
  await screen.findByText(/add a Schema Registry to this cluster/)
})
