import { render, screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { MemoryRouter } from 'react-router'
import { afterEach, expect, test, vi } from 'vitest'
import { App } from '@/app'
import { cluster, startServer, topic, topicDetails, topicPage } from '@/test-server'
import { parseSettings } from './create-topic'

afterEach(() => vi.unstubAllGlobals())

const open = (path: string) =>
  render(
    <MemoryRouter initialEntries={[path]}>
      <App />
    </MemoryRouter>,
  )

test('lists topics with their state', async () => {
  startServer([cluster()], {
    'GET /clusters/c1/topics?sort=name&page=1': {
      body: topicPage([topic(), topic({ name: 'logs', partitions: 1200, offline: 2, underReplicated: 1, sizeBytes: null })]),
    },
  })
  open('/c/c1/topics')
  const row = (await screen.findByText('logs')).closest('tr')!
  within(row).getByText('2 offline, 1 missing copies')
  within(row).getByText('1,200')
  within(row).getByText('Unknown')
  within(screen.getByText('orders').closest('tr')!).getByText('In sync')
})

test('searches, sorts and pages on the server', async () => {
  const user = userEvent.setup()
  const requests = startServer([cluster()], {
    'GET /clusters/c1/topics?sort=name&page=1': { body: topicPage([topic()], { total: 120 }) },
    'GET /clusters/c1/topics?sort=name&page=2': { body: topicPage([topic({ name: 'zeta' })], { total: 120, page: 2 }) },
  })
  open('/c/c1/topics')
  await screen.findByText('Page 1 of 3')
  await user.click(screen.getByRole('button', { name: 'Next' }))
  await screen.findByText('zeta')
  await user.click(screen.getByRole('button', { name: 'Disk used' }))
  await waitFor(() => expect(requests.at(-1)!.route).toBe('GET /clusters/c1/topics?sort=-size&page=1'))
  await user.keyboard('/pay')
  await waitFor(() => expect(requests.at(-1)!.route).toBe('GET /clusters/c1/topics?search=pay&sort=-size&page=1'))
})

test('keeps every letter typed in the search, and follows the address', async () => {
  const user = userEvent.setup({ delay: null })
  const requests = startServer([cluster()])
  open('/c/c1/topics?search=old')
  const input = await screen.findByLabelText<HTMLInputElement>('Search topics')
  expect(input.value).toBe('old')
  await user.clear(input)
  await user.type(input, 'kafscope')
  expect(input.value).toBe('kafscope')
  await waitFor(() => expect(requests.at(-1)!.route).toBe('GET /clusters/c1/topics?search=kafscope&sort=name&page=1'))
  expect(input.value).toBe('kafscope')
  // One request for the word, not one per letter.
  expect(requests.filter((r) => r.route.includes('search=k'))).toHaveLength(1)
  await user.click(screen.getAllByRole('link', { name: 'Topics' })[0]!)
  await waitFor(() => expect(input.value).toBe(''))
})

test('opens a topic from anywhere in its row', async () => {
  startServer([cluster()])
  open('/c/c1/topics')
  const row = (await screen.findByText('orders')).closest('tr')!
  await userEvent.click(within(row).getByText('In sync'))
  await screen.findByRole('heading', { level: 1, name: 'orders' })
})

test('offers no messages of a topic that does not exist', async () => {
  const body = { error: { code: 'topic_not_found', message: 'This topic does not exist.' } }
  startServer([cluster()], { 'GET /clusters/c1/topics/nope': { status: 404, body } })
  const { unmount } = open('/c/c1/topics/nope')
  await screen.findByText(body.error.message)
  expect(screen.queryByRole('link', { name: 'Browse messages' })).toBeNull()
  unmount()
  open('/c/c1/topics/orders')
  await screen.findByRole('link', { name: 'Browse messages' })
})

test('shows its own errors for an empty name and a bad number', async () => {
  const user = userEvent.setup()
  const body = { error: { code: 'invalid', message: 'Enter a name.', field: 'name' } }
  const requests = startServer([cluster()], { 'POST /clusters/c1/topics': { status: 400, body } })
  open('/c/c1/topics')
  await user.click(await screen.findByRole('button', { name: 'Create topic' }))
  const dialog = within(screen.getByRole('dialog'))
  await user.type(dialog.getByLabelText('Partitions'), '1.5')
  await user.click(dialog.getByRole('button', { name: 'Create topic' }))
  dialog.getByText('Use a whole number, 1 or more.')
  expect(document.activeElement).toBe(dialog.getByLabelText('Partitions'))
  expect(requests.some((r) => r.route.startsWith('POST'))).toBe(false)
  await user.clear(dialog.getByLabelText('Partitions'))
  await user.click(dialog.getByRole('button', { name: 'Create topic' }))
  await dialog.findByText('Enter a name.')
  expect(document.activeElement).toBe(dialog.getByLabelText('Name'))
})

test('creates a topic and shows an error next to its field', async () => {
  const user = userEvent.setup()
  const replies = {
    'POST /clusters/c1/topics': {
      status: 409,
      body: { error: { code: 'topic_exists', message: 'A topic named orders already exists.', field: 'name' } } as unknown,
    },
  }
  const requests = startServer([cluster()], replies)
  open('/c/c1/topics')
  await user.click(await screen.findByRole('button', { name: 'Create topic' }))
  const dialog = within(screen.getByRole('dialog'))
  await user.type(dialog.getByLabelText('Name'), 'orders')
  await user.type(dialog.getByLabelText('Partitions'), '3')
  await user.selectOptions(dialog.getByLabelText('Keep messages for'), '1 day')
  await user.type(dialog.getByLabelText('Other settings'), 'segment.ms')
  await user.click(dialog.getByRole('button', { name: 'Create topic' }))
  dialog.getByText('Write "segment.ms" as name=value.')
  await user.type(dialog.getByLabelText('Other settings'), '=5')
  await user.click(dialog.getByRole('button', { name: 'Create topic' }))
  await dialog.findByText('A topic named orders already exists.')
  expect(requests.findLast((r) => r.route.startsWith('POST'))!.body).toEqual({
    name: 'orders',
    partitions: 3,
    configs: { 'retention.ms': '86400000', 'segment.ms': '5' },
  })

  replies['POST /clusters/c1/topics'] = { status: 201, body: { name: 'orders' } }
  await user.click(dialog.getByRole('button', { name: 'Create topic' }))
  await screen.findByRole('heading', { name: 'orders' })
})

test('deletes a topic only after its name is typed', async () => {
  const user = userEvent.setup()
  const requests = startServer([cluster()], { 'DELETE /clusters/c1/topics/orders': { status: 204 } })
  open('/c/c1/topics/orders')
  await screen.findByText('About 1,500')
  await user.click(screen.getByRole('button', { name: 'Delete topic' }))
  const dialog = within(screen.getByRole('alertdialog'))
  const button = dialog.getByRole<HTMLButtonElement>('button', { name: 'Delete topic' })
  const input = dialog.getByLabelText('Type the name to confirm')
  await user.type(input, 'order{Enter}')
  expect(button.disabled).toBe(true)
  await user.type(input, 's')
  requests.length = 0
  await user.click(button)
  await screen.findByRole('heading', { name: 'Topics' })
  expect(requests[0]).toEqual({ route: 'DELETE /clusters/c1/topics/orders', body: { confirm: 'orders' } })
  expect(requests.some((r) => r.route.startsWith('GET /clusters/c1/topics/orders'))).toBe(false)
})

test('purges a topic and says how much went away', async () => {
  const user = userEvent.setup()
  startServer([cluster()], { 'POST /clusters/c1/topics/orders/purge': { body: { removed: 1500 } } })
  open('/c/c1/topics/orders')
  await user.click(await screen.findByRole('button', { name: 'Purge messages' }))
  await user.type(screen.getByLabelText('Type the name to confirm'), 'orders{Enter}')
  await screen.findByText(/Purged about 1,500 messages/)
  expect(screen.queryByRole('alertdialog')).toBeNull()
})

test('edits a setting and resets it', async () => {
  const user = userEvent.setup()
  const requests = startServer([cluster()], {
    'GET /clusters/c1/topics/orders/configs': {
      body: [{ name: 'retention.ms', value: '86400000', sensitive: false, source: 'topic', default: '604800000' }],
    },
    'PATCH /clusters/c1/topics/orders/configs': { status: 204 },
  })
  open('/c/c1/topics/orders?tab=settings')
  const row = (await screen.findByText('86400000')).closest('tr')!
  within(row).getByText('1 day')
  await user.click(within(row).getByRole('button', { name: 'Edit retention.ms' }))
  const input = screen.getByLabelText('retention.ms')
  await user.clear(input)
  await user.type(input, '3600000')
  screen.getByText('That is 1 hour. Default: 604800000')
  await user.click(screen.getByRole('button', { name: 'Save' }))
  await waitFor(() => expect(screen.queryByRole('dialog')).toBeNull())
  await user.click(screen.getByRole('button', { name: 'Edit retention.ms' }))
  await user.click(screen.getByRole('button', { name: 'Use the default' }))
  await waitFor(() => expect(screen.queryByRole('dialog')).toBeNull())
  expect(requests.filter((r) => r.route.startsWith('PATCH')).map((r) => r.body)).toEqual([
    { set: { 'retention.ms': '3600000' } },
    { reset: ['retention.ms'] },
  ])
})

test('offers no changes on read-only clusters and internal topics', async () => {
  startServer([cluster({ readOnly: true })])
  const { unmount } = open('/c/c1/topics/orders?tab=settings')
  await screen.findByText('Read-only')
  await screen.findByText('log.dirs')
  expect(screen.queryByRole('button', { name: /Add|Add|Delete|Purge|Edit/ })).toBeNull()
  unmount()

  startServer([cluster()], { 'GET /clusters/c1/topics/orders': { body: topicDetails({ internal: true }) } })
  open('/c/c1/topics/orders')
  await screen.findByText('Internal topic, used by Kafka itself')
  expect(screen.queryByRole('button', { name: /Add|Delete|Purge/ })).toBeNull()
})

test('reads settings lines', () => {
  expect(parseSettings(' a = 1 \n\nb=x=y')).toEqual({ configs: { a: '1', b: 'x=y' } })
  expect(parseSettings('=1').bad).toBe('=1')
})

test('adds partitions after a warning about keys', async () => {
  const user = userEvent.setup()
  const requests = startServer([cluster({ name: 'Prod' })], {
    'GET /clusters/c1/topics/orders': { body: topicDetails({ partitions: 3 }) },
    'POST /clusters/c1/topics/orders/partitions': { status: 204 },
  })
  open('/c/c1/topics/orders')
  await user.click(await screen.findByRole('button', { name: 'Add partitions' }))
  const dialog = within(screen.getByRole('dialog'))
  dialog.getByText('Prod')
  dialog.getByText(/same key may go to another partition/)
  const total = dialog.getByLabelText('New number of partitions')
  await user.type(total, '3')
  expect(dialog.getByRole<HTMLButtonElement>('button', { name: 'Add partitions' }).disabled).toBe(true)
  await user.clear(total)
  await user.type(total, '4')
  await user.click(dialog.getByRole('button', { name: 'Add 1 partition' }))
  await waitFor(() => expect(screen.queryByRole('dialog')).toBeNull())
  expect(requests.find((r) => r.route.endsWith('/partitions'))!.body).toEqual({ total: 4 })
})

test('shows why partitions could not be added', async () => {
  const user = userEvent.setup()
  startServer([cluster()], {
    'POST /clusters/c1/topics/orders/partitions': {
      status: 400,
      body: { error: { code: 'invalid_input', field: 'total', message: 'The topic already has 9.' } },
    },
  })
  open('/c/c1/topics/orders')
  await user.click(await screen.findByRole('button', { name: 'Add partitions' }))
  await user.type(screen.getByLabelText('New number of partitions'), '9{Enter}')
  await screen.findByText('The topic already has 9.')
  screen.getByRole('dialog')
})
