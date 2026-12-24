import { render, screen, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { MemoryRouter } from 'react-router'
import { afterEach, expect, test, vi } from 'vitest'
import { App } from '@/app'
import { cluster, connector, connectorDetails, connectorPage, startServer } from '@/test-server'
import { reasonIn } from './connector-state'

afterEach(() => vi.unstubAllGlobals())

const main = { name: 'main', url: 'http://connect:8083', username: '', hasPassword: false }
const withConnect = cluster({ connect: [main] })
const path = '/clusters/c1/connectors/main/orders-sink'
const trace = `org.apache.kafka.connect.errors.ConnectException: Tolerance exceeded in error handler
\tat org.apache.kafka.connect.runtime.Worker.run(Worker.java:1)
Caused by: org.apache.kafka.connect.errors.DataException: This is not JSON
\t... 4 more`
const failed = connectorDetails({
  failed: true,
  tasks: [
    { id: 0, state: 'FAILED', worker: 'w:1', trace },
    { id: 1, state: 'RUNNING', worker: 'w:1' },
    { id: 2, state: 'FAILED', worker: 'w:2', trace },
  ],
})
const open = (at: string) =>
  render(
    <MemoryRouter initialEntries={[at]}>
      <App />
    </MemoryRouter>,
  )

test('finds the cause in a stack trace', () => {
  expect(reasonIn(trace)).toBe('DataException: This is not JSON')
  expect(reasonIn('java.lang.NullPointerException\n\tat x')).toBe('NullPointerException')
  expect(reasonIn('Lost connection to db.example.com: gone')).toBe('Lost connection to db.example.com: gone')
})

test('lists connectors with failures, and says which address does not work', async () => {
  startServer([cluster({ connect: [main, { ...main, name: 'other' }] })], {
    'GET /clusters/c1/connectors?sort=state&page=1': {
      body: connectorPage([connector({ failed: true, tasks: failed.tasks }), connector({ name: 'users', type: 'source' })], {
        problems: ["Can't connect to Kafka Connect (other)."],
      }),
    },
  })
  open('/c/c1/connect')
  expect((await screen.findByRole('link', { name: 'orders-sink' })).getAttribute('href')).toBe('/c/c1/connect/main/orders-sink')
  screen.getByText("Can't connect to Kafka Connect (other).")
  screen.getByText('2 failed,')
  screen.getByText('Into Kafka')
  screen.getByRole('columnheader', { name: 'Connect cluster' })
  within(screen.getByRole('navigation', { name: 'Main' })).getByRole('link', { name: 'Connect' })
})

test('is not in the menu without an address, and the page explains how to add one', async () => {
  startServer([cluster()])
  open('/c/c1/connect')
  await screen.findByText('This cluster has no Kafka Connect address')
  expect(screen.getByRole('link', { name: 'Edit connection' }).getAttribute('href')).toBe('/clusters/c1/edit')
  expect(within(screen.getByRole('navigation', { name: 'Main' })).queryByRole('link', { name: 'Connect' })).toBeNull()
})

test('shows why a task failed and restarts it', async () => {
  const user = userEvent.setup()
  const requests = startServer([withConnect], {
    [`GET ${path}`]: { body: failed },
    [`POST ${path}/restart-failed`]: { body: failed },
    [`POST ${path}/tasks/0/restart`]: { body: connectorDetails() },
  })
  open('/c/c1/connect/main/orders-sink')
  await screen.findByText('DataException: This is not JSON')
  screen.getByRole('heading', { name: 'Why tasks 0, 2 failed' })
  expect(screen.getByRole('link', { name: 'connect-orders-sink' }).getAttribute('href')).toBe('/c/c1/consumers/connect-orders-sink')
  await user.click(screen.getByRole('button', { name: 'Restart failed' }))
  await screen.findByText('Restarted, but it failed again. Fix the cause first.')
  await user.click(screen.getByRole('button', { name: 'Restart task 0' }))
  await screen.findByText('Restarted task 0.')
  expect(screen.queryByText('DataException: This is not JSON')).toBeNull()
  expect(requests.filter((r) => r.route.startsWith('POST')).map((r) => r.route)).toEqual([
    `POST ${path}/restart-failed`,
    `POST ${path}/tasks/0/restart`,
  ])
})

test('asks before it pauses, and resumes', async () => {
  const user = userEvent.setup()
  const requests = startServer([withConnect], {
    [`GET ${path}`]: { body: connectorDetails() },
    [`POST ${path}/pause`]: { body: connectorDetails({ state: 'PAUSED', tasks: [{ id: 0, state: 'PAUSED', worker: 'w' }] }) },
    [`POST ${path}/resume`]: { status: 502, body: { error: { code: 'connect_error', message: 'Try again in a few seconds.' } } },
  })
  open('/c/c1/connect/main/orders-sink')
  await user.click(await screen.findByRole('button', { name: 'Pause' }))
  expect(requests.some((r) => r.route.startsWith('POST'))).toBe(false)
  await user.click(screen.getByRole('button', { name: 'Pause connector' }))
  await screen.findByText('Paused.')
  await user.click(screen.getByRole('button', { name: 'Resume' }))
  await screen.findByText('Try again in a few seconds.')
})

test('hides secrets, and read-only clusters have no actions', async () => {
  const user = userEvent.setup()
  startServer([cluster({ readOnly: true, connect: [main] })], { [`GET ${path}`]: { body: failed } })
  open('/c/c1/connect/main/orders-sink')
  await user.click(await screen.findByRole('link', { name: 'Settings' }))
  screen.getByText('Hidden, because it may be a secret')
  await user.type(screen.getByLabelText('Search settings'), 'topics')
  expect(screen.queryByText('connection.password')).toBeNull()
  expect(screen.queryByRole('button', { name: /Restart|Pause|Stop/ })).toBeNull()
})

test('the cluster form has several Connect addresses and keeps saved passwords', async () => {
  const user = userEvent.setup()
  const saved = { name: 'main', url: 'https://a', username: 'me', hasPassword: true }
  const requests = startServer([cluster({ connect: [saved] })])
  open('/clusters/c1/edit')
  await screen.findByText('Leave empty to keep the saved password.')
  await user.click(screen.getByRole('button', { name: 'Add address' }))
  const second = within(screen.getByRole('group', { name: 'Kafka Connect 2' }))
  await user.type(second.getByLabelText('Connect address'), 'http://b')
  await user.type(second.getByLabelText('Connect username'), 'you')
  await user.type(second.getByLabelText('Connect password'), 'pw')
  second.getByText('With http, the password is sent unencrypted over the network.')
  await user.click(screen.getByRole('button', { name: 'Test connection' }))
  expect(requests.at(-1)!.body.connect).toEqual([
    { name: 'main', url: 'https://a', username: 'me' },
    { name: '', url: 'http://b', username: 'you', password: 'pw' },
  ])
  await user.click(second.getByRole('button', { name: 'Remove' }))
  expect(screen.queryByRole('group', { name: 'Kafka Connect 2' })).toBeNull()
})
