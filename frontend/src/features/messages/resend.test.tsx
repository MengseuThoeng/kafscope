import { render, screen, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { MemoryRouter } from 'react-router'
import { afterEach, expect, test, vi } from 'vitest'
import { App } from '@/app'
import type { Failure } from './api'
import { cluster, message, messagePage, startServer } from '@/test-server'

afterEach(() => vi.unstubAllGlobals())

const failure: Failure = {
  topic: 'orders',
  partition: 2,
  offset: 41,
  error: 'Card service timed out',
  exception: 'java.net.SocketTimeoutException',
  consumer: 'billing',
}
const api = '/clusters/c1/topics/orders.DLT/messages'
const list = { body: messagePage([message(3, 'c', { failure }), message(2, 'b', { failure }), message(1, 'a')]) }
const open = (path = '/c/c1/messages/orders.DLT') =>
  render(
    <MemoryRouter initialEntries={[path]}>
      <App />
    </MemoryRouter>,
  )

test('shows why messages failed and sends them back after a preview', async () => {
  const user = userEvent.setup()
  const skipped = { partition: 0, offset: 1, reason: "Its headers don't say which topic it came from." }
  const result = { targets: [{ topic: 'orders', messages: 2 }], notSent: [skipped], removedHeaders: ['kafka_dlt-original-topic'] }
  const requests = startServer([cluster()], {
    [`GET ${api}?`]: list,
    [`POST ${api}/resend/preview`]: { body: result },
    [`POST ${api}/resend`]: { body: { ...result, removedHeaders: [] } },
  })
  open()
  await screen.findAllByText('Card service timed out')
  screen.getByText('Not given')

  await user.click(screen.getByRole('button', { name: 'Open message at partition 0, offset 3' }))
  const panel = within(screen.getByRole('dialog', { name: 'Message' }))
  panel.getByText('java.net.SocketTimeoutException')
  expect(panel.getByRole('link', { name: 'orders, partition 2, offset 41' }).getAttribute('href')).toBe(
    '/c/c1/messages/orders?from=offset&partition=2&offset=41',
  )
  await user.click(panel.getByRole('button', { name: 'Close' }))

  await user.click(screen.getByRole('checkbox', { name: 'Select all loaded messages' }))
  screen.getByText('3 messages selected')
  // Checking a box must not open the message.
  expect(screen.queryByRole('dialog')).toBeNull()
  await user.click(screen.getByRole('button', { name: 'Send back' }))
  await screen.findByText('Stays out: 1 message')
  screen.getByText('Removes 1 header about the failure')
  expect(requests.some((r) => r.route === `POST ${api}/resend`)).toBe(false)
  await user.click(screen.getByRole('button', { name: 'Send 2 messages' }))
  await screen.findByText('Sent 2 messages. Kafka has stored them.')
  expect(requests.find((r) => r.route === `POST ${api}/resend`)!.body).toEqual({
    messages: [3, 2, 1].map((offset) => ({ partition: 0, offset })),
    to: '',
  })
  await user.click(screen.getByRole('button', { name: 'Done' }))
  expect(screen.getAllByText('Sent back')).toHaveLength(2)
  // What could not be sent stays selected.
  screen.getByText('1 message selected')
})

test('asks for a topic when the headers have none', async () => {
  const user = userEvent.setup()
  const requests = startServer([cluster()], {
    [`GET ${api}?`]: { body: messagePage([message(1, 'a')]) },
    [`POST ${api}/resend/preview`]: { body: { targets: [{ topic: 'orders', messages: 1 }], notSent: [], removedHeaders: [] } },
  })
  open()
  await user.click(await screen.findByRole('checkbox', { name: 'Select message at partition 0, offset 1' }))
  await user.click(screen.getByRole('button', { name: 'Send back' }))
  const topic = screen.getByLabelText('Topic')
  expect(topic).toHaveProperty('value', 'orders')
  expect(requests.some((r) => r.route.includes('/resend'))).toBe(false)
  await user.click(screen.getByRole('button', { name: 'Preview' }))
  await screen.findByRole('button', { name: 'Send 1 message' })
  expect(requests.at(-1)!.body.to).toBe('orders')
  // Another topic needs another preview.
  await user.type(topic, '2')
  screen.getByRole('button', { name: 'Preview' })
})

test('read-only clusters show the errors but send nothing', async () => {
  startServer([cluster({ readOnly: true })], { [`GET ${api}?`]: list })
  open()
  await screen.findAllByText('Card service timed out')
  expect(screen.queryByRole('checkbox')).toBeNull()
})

test('ordinary topics have no checkboxes or error column', async () => {
  startServer([cluster()], { 'GET /clusters/c1/topics/orders/messages?': { body: messagePage([message(1, 'a')]) } })
  open('/c/c1/messages/orders')
  await screen.findByText('a')
  expect(screen.queryByRole('checkbox')).toBeNull()
  expect(screen.queryByRole('columnheader', { name: 'Error' })).toBeNull()
})
