import { render, screen, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { MemoryRouter } from 'react-router'
import { afterEach, expect, test, vi } from 'vitest'
import { App } from '@/app'
import { cluster, message, messagePage, startServer, topicDetails } from '@/test-server'
import { readValue } from './send-message'

afterEach(() => vi.unstubAllGlobals())

const open = (path = '/c/c1/topics/orders') =>
  render(
    <MemoryRouter initialEntries={[path]}>
      <App />
    </MemoryRouter>,
  )

const partition = (id: number) => ({ id, leader: 1, replicas: [1], inSync: [1], start: 0, end: 10, sizeBytes: 1 })
const twoPartitions = { 'GET /clusters/c1/topics/orders': { body: topicDetails({ partitionList: [partition(0), partition(1)] }) } }
const sent = { 'POST /clusters/c1/topics/orders/messages': { status: 201, body: { partition: 1, offset: 41, timestamp: 0 } } }

async function openDialog() {
  const user = userEvent.setup()
  await user.click(await screen.findByRole('button', { name: 'Send message' }))
  return { user, dialog: within(screen.getByRole('dialog')) }
}

test('sends a message with a key, a partition and headers, and links to it', async () => {
  const requests = startServer([cluster()], { ...twoPartitions, ...sent })
  open()
  const { user, dialog } = await openDialog()
  await user.type(dialog.getByLabelText('Key'), 'user-7')
  await user.selectOptions(dialog.getByLabelText('Partition'), '1')
  await user.type(dialog.getByRole('textbox', { name: 'Value' }), 'hello')
  await user.click(dialog.getByRole('button', { name: 'Add header' }))
  expect(document.activeElement).toBe(dialog.getByLabelText('Header 1 name'))
  await user.keyboard('source')
  await user.type(dialog.getByLabelText('Header 1 value'), 'ui')
  await user.click(dialog.getByRole('button', { name: 'Send message' }))
  await dialog.findByText(/Sent to partition 1 at offset 41/)
  expect(requests.findLast((r) => r.route.startsWith('POST'))).toEqual({
    route: 'POST /clusters/c1/topics/orders/messages',
    body: { partition: 1, key: { text: 'user-7' }, value: { text: 'hello' }, headers: [{ key: 'source', value: { text: 'ui' } }] },
  })
  expect(dialog.getByRole('link', { name: 'View it' }).getAttribute('href')).toBe(
    '/c/c1/messages/orders?from=offset&partition=1&offset=41',
  )
  // The form stays filled for the next one.
  expect(dialog.getByLabelText<HTMLInputElement>('Key').value).toBe('user-7')
})

test('checks JSON before sending, and sends it as typed', async () => {
  const requests = startServer([cluster()], sent)
  open()
  const { user, dialog } = await openDialog()
  await user.selectOptions(dialog.getByLabelText('Value format'), 'json')
  const value = dialog.getByRole('textbox', { name: 'Value' })
  await user.type(value, '{{"id": 9007199254740993')
  await user.keyboard('{Control>}{Enter}{/Control}')
  dialog.getByText('This is not valid JSON. Fix it, or send it as text.')
  expect(requests.some((r) => r.route.startsWith('POST'))).toBe(false)

  await user.type(value, '}')
  await user.click(dialog.getByRole('button', { name: 'Format JSON' }))
  expect((value as HTMLTextAreaElement).value).toBe('{\n  "id": 9007199254740993\n}')
  await user.click(dialog.getByRole('button', { name: 'Send message' }))
  await dialog.findByText(/Sent to partition/)
  expect(requests.findLast((r) => r.route.startsWith('POST'))!.body).toEqual({ partition: null, key: null, value: { text: '{\n  "id": 9007199254740993\n}' }, headers: [] })
})

test('sends null as the value, and shows errors next to their field', async () => {
  const requests = startServer([cluster()], {
    'POST /clusters/c1/topics/orders/messages': {
      status: 400,
      body: { error: { code: 'invalid_input', field: 'key', message: 'This topic is compacted, so every message needs a key.' } },
    },
  })
  open()
  const { user, dialog } = await openDialog()
  await user.click(dialog.getByLabelText('No value'))
  await user.click(dialog.getByRole('button', { name: 'Send message' }))
  await dialog.findByText('This topic is compacted, so every message needs a key.')
  expect(dialog.getByLabelText('Key').getAttribute('aria-invalid')).toBe('true')
  expect(requests.findLast((r) => r.route.startsWith('POST'))!.body.value).toBeNull()
})

test('reads base64', () => {
  expect(readValue('AAE=\n/w==', 'base64')).toEqual({ error: 'This is not valid base64.' })
  expect(readValue(' AAH/ ', 'base64')).toEqual({ data: { base64: 'AAH/' } })
  expect(readValue('not json', 'text')).toEqual({ data: { text: 'not json' } })
})

test('offers no sending on read-only clusters and internal topics', async () => {
  startServer([cluster({ readOnly: true })])
  const { unmount } = open()
  await screen.findByText('About 1,500')
  expect(screen.queryByRole('button', { name: 'Send message' })).toBeNull()
  unmount()
  vi.unstubAllGlobals()
  startServer([cluster()], { 'GET /clusters/c1/topics/__consumer_offsets': { body: topicDetails({ name: '__consumer_offsets', internal: true }) } })
  open('/c/c1/topics/__consumer_offsets')
  await screen.findByText(/Internal topic/)
  expect(screen.queryByRole('button', { name: 'Send message' })).toBeNull()
})

const browse = (m: ReturnType<typeof message>) => ({ 'GET /clusters/c1/topics/orders/messages?': { body: messagePage([m]) } })
const binary = (base64: string) => ({ base64, size: 3, truncated: false })

async function openPanel() {
  const user = userEvent.setup()
  await user.click(await screen.findByRole('button', { name: /^Open message/ }))
  return { user, panel: within(await screen.findByRole('dialog', { name: 'Message' })) }
}

test('copies a message exactly, also binary, null and empty parts', async () => {
  const value = '{"id":9007199254740993}'
  const original = message(7, value, {
    partition: 1,
    key: binary('AAH/'),
    headers: [
      { key: 'trace', value: binary('/wAB') },
      { key: 'none', value: null },
      { key: 'empty', value: { text: '', size: 0, truncated: false } },
    ],
  })
  const requests = startServer([cluster({ name: 'Prod' })], { ...twoPartitions, ...browse(original), ...sent })
  open('/c/c1/messages/orders')
  const { user, panel } = await openPanel()
  await user.click(panel.getByRole('button', { name: 'Copy to new message' }))
  const dialog = within(await screen.findByRole('dialog', { name: 'Send message' }))
  dialog.getByText('Prod')
  dialog.getByText(/Copied from partition 1/)
  dialog.getByText('Binary, shown as Base64.')
  expect(dialog.getByLabelText<HTMLSelectElement>('Value format').value).toBe('json')
  expect(document.activeElement).toBe(dialog.getByLabelText('Key'))
  await user.click(dialog.getByRole('button', { name: 'Send message' }))
  await dialog.findByText(/Sent to partition/)
  expect(requests.findLast((r) => r.route.startsWith('POST'))!.body).toEqual({
    partition: null,
    key: { base64: 'AAH/' },
    value: { text: value },
    headers: [
      { key: 'trace', value: { base64: '/wAB' } },
      { key: 'none', value: null },
      { key: 'empty', value: { text: '' } },
    ],
  })
})

test('checks a changed binary key, and typing over it starts as text', async () => {
  const requests = startServer([cluster()], { ...browse(message(7, 'x', { key: binary('AAH/') })), ...sent })
  open('/c/c1/messages/orders')
  const { user, panel } = await openPanel()
  await user.click(panel.getByRole('button', { name: 'Copy to new message' }))
  const dialog = within(await screen.findByRole('dialog', { name: 'Send message' }))
  const key = dialog.getByLabelText('Key')
  await user.type(key, '!')
  await user.click(dialog.getByRole('button', { name: 'Send message' }))
  dialog.getByText('This is not valid base64.')
  expect(requests.some((r) => r.route.startsWith('POST'))).toBe(false)
  await user.clear(key)
  // J and K move between messages in the panel, but not from here.
  await user.type(key, 'jk')
  await user.click(dialog.getByRole('button', { name: 'Send message' }))
  await dialog.findByText(/Sent to partition/)
  expect(requests.findLast((r) => r.route.startsWith('POST'))!.body.key).toEqual({ text: 'jk' })
})

test('does not copy on read-only clusters, or messages that are cut off', async () => {
  startServer([cluster({ readOnly: true })], browse(message(7, 'x')))
  const { unmount } = open('/c/c1/messages/orders')
  const { panel } = await openPanel()
  expect(panel.queryByRole('button', { name: 'Copy to new message' })).toBeNull()
  unmount()
  vi.unstubAllGlobals()
  const cut = message(7, '', { value: { text: 'start', size: 9_000_000, truncated: true } })
  startServer([cluster()], { ...browse(cut), 'GET /clusters/c1/topics/orders/messages/0/7': { body: cut } })
  open('/c/c1/messages/orders')
  const second = await openPanel()
  expect((await second.panel.findByRole<HTMLButtonElement>('button', { name: 'Copy to new message' })).disabled).toBe(true)
})
