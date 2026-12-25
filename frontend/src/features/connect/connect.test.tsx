import { render, screen, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { MemoryRouter } from 'react-router'
import { afterEach, expect, test, vi } from 'vitest'
import { App } from '@/app'
import { cluster, connector, connectorDetails, connectorPage, startServer } from '@/test-server'
import type { SettingDefinition } from './api'
import { reasonIn } from './connector-state'
import { parseConnector } from './paste-json'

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

const definition = (name: string, over: Partial<SettingDefinition> = {}): SettingDefinition => ({
  name,
  label: '',
  type: 'STRING',
  required: false,
  default: null,
  importance: 'LOW',
  help: '',
  values: [],
  ...over,
})
const pg = 'io.debezium.PostgresConnector'
const editor = {
  'GET /clusters/c1/connect/main/plugins': { body: [{ class: pg, type: 'source', version: '3' }] },
  [`GET /clusters/c1/connect/main/plugins/${pg}/settings`]: {
    body: [
      definition('db.password', { type: 'PASSWORD', importance: 'HIGH' }),
      definition('db.host', { required: true, help: 'Where it is. It must be reachable.' }),
      definition('snapshot', { type: 'BOOLEAN', default: 'true' }),
    ],
  },
}

test('creates a connector, and shows what Kafka Connect finds wrong at the setting', async () => {
  const user = userEvent.setup()
  const checks = [
    { setting: 'db.host', message: 'Login failed.' },
    { setting: 'topic.prefix', message: 'This needs a value.' },
  ]
  const check = { body: { problems: checks } }
  const requests = startServer([withConnect], {
    ...editor,
    'POST /clusters/c1/connectors/main/check': check,
    'POST /clusters/c1/connectors/main': { status: 201, body: connectorDetails({ name: 'pg' }) },
    'GET /clusters/c1/connectors/main/pg': { body: connectorDetails({ name: 'pg' }) },
  })
  open('/c/c1/connect/new')
  await user.selectOptions(await screen.findByLabelText('Class'), await screen.findByRole('option', { name: 'PostgresConnector' }))
  await user.type(screen.getByLabelText('Name'), 'pg')
  await user.type(await screen.findByLabelText('db.host'), 'db')
  const password = screen.getByLabelText<HTMLInputElement>('db.password')
  expect(password.type).toBe('password')
  await user.type(password, 'pw')
  expect(screen.queryByLabelText('snapshot')).toBeNull()
  await user.type(screen.getByLabelText('Add a setting'), 'snapshot{Enter}')
  await user.selectOptions(screen.getByLabelText('snapshot'), 'false')
  await user.click(screen.getByRole('button', { name: 'Create connector' }))

  await screen.findByText('Fix 2 settings above, then try again.')
  screen.getByText('Login failed.')
  expect(requests.some((r) => r.route === 'POST /clusters/c1/connectors/main')).toBe(false)
  await user.type(screen.getByLabelText('topic.prefix'), 'shop')
  check.body.problems = []
  await user.click(screen.getByRole('button', { name: 'Create connector' }))
  await screen.findByRole('heading', { name: 'pg' })
  expect(requests.find((r) => r.route === 'POST /clusters/c1/connectors/main')!.body).toEqual({
    name: 'pg',
    settings: [
      { name: 'connector.class', value: pg },
      { name: 'db.host', value: 'db' },
      { name: 'db.password', value: 'pw' },
      { name: 'snapshot', value: 'false' },
      { name: 'topic.prefix', value: 'shop' },
    ],
  })
})

test('editing keeps secrets that were not shown', async () => {
  const user = userEvent.setup()
  const now = connectorDetails({
    class: pg,
    config: [
      { name: 'connector.class', value: pg, hidden: false },
      { name: 'db.host', value: 'db', hidden: false },
      { name: 'db.password', value: '', hidden: true },
      { name: 'db.url', value: 'pg://u:hidden@db', hidden: true },
      { name: 'name', value: 'orders-sink', hidden: false },
      { name: 'old', value: '1', hidden: false },
    ],
  })
  const requests = startServer([withConnect], {
    ...editor,
    [`GET ${path}`]: { body: now },
    [`POST ${path}/check`]: { body: { problems: [] } },
    [`PUT ${path}`]: { body: now },
  })
  open('/c/c1/connect/main/orders-sink?tab=settings')
  await user.click(await screen.findByRole('link', { name: 'Edit settings' }))
  const host = await screen.findByLabelText('db.host')
  await user.clear(host)
  await user.type(host, 'db2')
  await user.click(screen.getByRole('button', { name: 'Remove old' }))
  expect(screen.queryByLabelText('name')).toBeNull()
  await user.click(screen.getByRole('button', { name: 'Check settings' }))
  await screen.findByText('Kafka Connect found no problems.')
  expect(requests.some((r) => r.route.startsWith('PUT'))).toBe(false)
  await user.click(screen.getByRole('button', { name: 'Save and restart' }))
  await screen.findByRole('link', { name: 'Tasks' })
  expect(requests.find((r) => r.route === `PUT ${path}`)!.body).toEqual({
    settings: [
      { name: 'connector.class', keep: true },
      { name: 'db.host', value: 'db2' },
      { name: 'db.password', keep: true },
      { name: 'db.url', keep: true },
    ],
  })
})

test('fills in the form from JSON', async () => {
  expect(parseConnector('{"name":"a","config":{"x":1,"y":true,"z":null,"name":"a"}}')).toEqual({ name: 'a', config: { x: '1', y: 'true' } })
  expect(parseConnector('{"name":"b","x":"1"}')).toEqual({ name: 'b', config: { x: '1' } })
  expect(() => parseConnector('{')).toThrow('not valid JSON')
  expect(() => parseConnector('{"x":[1]}')).toThrow('must be text')
  expect(() => parseConnector('{"x":12345678901234567890}')).toThrow('in quotes')

  const user = userEvent.setup()
  startServer([withConnect], editor)
  open('/c/c1/connect/new')
  await user.click(await screen.findByRole('button', { name: 'Paste JSON' }))
  await user.click(screen.getByLabelText('Settings'))
  await user.paste(`{"name":"pg","config":{"connector.class":"${pg}","db.host":"h","own":"line 1\\nline 2"}}`)
  await user.click(screen.getByRole('button', { name: 'Fill in' }))
  expect((await screen.findByLabelText<HTMLInputElement>('db.host')).value).toBe('h')
  expect(screen.getByLabelText<HTMLTextAreaElement>('own').value).toBe('line 1\nline 2')
  expect(screen.getByLabelText<HTMLInputElement>('Name').value).toBe('pg')
})

test('deletes a connector after its name is typed', async () => {
  const user = userEvent.setup()
  const requests = startServer([withConnect], {
    [`GET ${path}`]: { body: connectorDetails() },
    [`DELETE ${path}`]: { status: 204 },
    'GET /clusters/c1/connectors?sort=state&page=1': { body: connectorPage([]) },
  })
  open('/c/c1/connect/main/orders-sink')
  await user.click(await screen.findByRole('button', { name: 'Delete' }))
  const confirm = screen.getByRole<HTMLButtonElement>('button', { name: 'Delete connector' })
  expect(confirm.disabled).toBe(true)
  await user.type(screen.getByLabelText('Type the name to confirm'), 'orders-sink')
  await user.click(confirm)
  await screen.findByText('There are no connectors yet')
  expect(requests.find((r) => r.route === `DELETE ${path}`)!.body).toEqual({ confirm: 'orders-sink' })
})

test('viewers and read-only clusters get no form', async () => {
  startServer([cluster({ readOnly: true, connect: [main] })])
  open('/c/c1/connect/new')
  await screen.findByText("You can't change connectors here")
})
