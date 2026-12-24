import { render, screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { MemoryRouter } from 'react-router'
import { afterEach, beforeEach, expect, test, vi } from 'vitest'
import { App } from '@/app'
import { cluster, startServer } from '@/test-server'

beforeEach(() => localStorage.clear())
afterEach(() => vi.unstubAllGlobals())

const open = (path: string) =>
  render(
    <MemoryRouter initialEntries={[path]}>
      <App />
    </MemoryRouter>,
  )
const click = async (name: string) => userEvent.click(await screen.findByRole('button', { name }))
const type = async (label: string, text: string) => userEvent.type(await screen.findByLabelText(label), text)

const secured = () =>
  cluster({
    tls: { enabled: true, skipVerify: false, caCert: 'ca', clientCert: '', hasClientKey: false },
    sasl: { mechanism: 'SCRAM-SHA-512', username: 'app', hasPassword: true },
  })

test('adds a cluster and opens it', async () => {
  const requests = startServer([])
  open('/clusters/new')
  await type('Name', 'Prod')
  await type('Bootstrap servers', 'a:9092, b:9092 c:9092')
  await userEvent.selectOptions(screen.getByLabelText('Login (SASL)'), 'PLAIN')
  await type('Username', 'me')
  await type('Password', 'pw')
  screen.getByText(/sends the password unencrypted/)
  await userEvent.click(within(screen.getByRole('dialog')).getByRole('button', { name: 'Add cluster' }))

  await screen.findByRole('button', { name: 'Cluster: Prod' })
  expect(requests.find((r) => r.route === 'POST /clusters')?.body).toMatchObject({
    name: 'Prod',
    bootstrapServers: ['a:9092', 'b:9092', 'c:9092'],
    sasl: { mechanism: 'PLAIN', username: 'me', password: 'pw' },
  })
})

test('opens a cluster from its row, but not from the buttons in it', async () => {
  startServer([cluster()])
  open('/clusters')
  await click('Remove Local')
  await click('Cancel')
  screen.getByRole('heading', { level: 1, name: 'Clusters' })
  await userEvent.click(screen.getByText('kafka:9092'))
  await screen.findByRole('heading', { level: 1, name: 'Brokers' })
})

test('Cancel closes the form', async () => {
  startServer([])
  open('/clusters/new')
  await click('Cancel')
  await waitFor(() => expect(screen.queryByRole('dialog')).toBeNull())
})

test('shows a server error next to its field and focuses it', async () => {
  const body = { error: { code: 'name_taken', message: 'Another cluster already uses this name.', field: 'name' } }
  startServer([], { 'POST /clusters': { status: 409, body } })
  open('/clusters/new')
  await type('Bootstrap servers', 'a:1')
  await userEvent.click(within(screen.getByRole('dialog')).getByRole('button', { name: 'Add cluster' }))
  const name = await screen.findByLabelText('Name')
  await waitFor(() => expect(name.getAttribute('aria-invalid')).toBe('true'))
  expect(document.activeElement).toBe(name)
  screen.getByText(body.error.message)
})

test('editing keeps the saved password unless a new one is typed', async () => {
  const requests = startServer([secured()])
  open('/clusters/c1/edit')
  await screen.findByText('Leave empty to keep the saved password.')
  await click('Test connection')
  await screen.findByText('Connected. The cluster has 1 broker.')
  const sent = requests.find((r) => r.route === 'POST /clusters/test')!.body!
  expect(sent).toMatchObject({ id: 'c1', tls: { caCert: 'ca' }, sasl: { username: 'app' } })
  expect(sent.sasl).not.toHaveProperty('password')

  await type('Password', 'new')
  expect(screen.queryByText('Connected. The cluster has 1 broker.')).toBeNull()
  await click('Save changes')
  await waitFor(() => expect(screen.queryByRole('dialog')).toBeNull())
  expect(requests.find((r) => r.route === 'PUT /clusters/c1')?.body?.sasl.password).toBe('new')
})

test('a failed connection test explains why', async () => {
  const body = { error: { code: 'cluster_unreachable', message: "Can't connect to a:1." } }
  startServer([], { 'POST /clusters/test': { status: 502, body } })
  open('/clusters/new')
  await type('Bootstrap servers', 'a:1')
  await click('Test connection')
  await screen.findByText("Can't connect to a:1.")
})

test('removes a cluster after confirmation', async () => {
  const requests = startServer([cluster()])
  open('/clusters')
  await click('Remove Local')
  await click('Cancel')
  expect(requests.some((r) => r.route.startsWith('DELETE'))).toBe(false)
  await click('Remove Local')
  await click('Remove')
  await screen.findByRole('heading', { name: 'Connect your first cluster' })
  const removed = requests.findIndex((r) => r.route.startsWith('DELETE'))
  expect(requests.slice(removed).some((r) => r.route.endsWith('/status'))).toBe(false)
})

test('clusters from the environment cannot be changed', async () => {
  startServer([cluster({ managed: true })])
  open('/clusters/c1/edit')
  await screen.findByText('Set by environment')
  expect(screen.queryByRole('button', { name: 'Remove Local' })).toBeNull()
  expect(screen.queryByRole('dialog')).toBeNull()
})

test('the search field takes over / and filters', async () => {
  startServer([cluster(), cluster({ id: 'c2', name: 'Prod', bootstrapServers: ['prod-1:9092'] })])
  open('/clusters')
  await screen.findByRole('link', { name: 'Prod' })
  await userEvent.keyboard('/prod-1')
  expect(screen.queryByRole('link', { name: 'Local' })).toBeNull()
  screen.getByRole('link', { name: 'Prod' })
})

test('a cluster that is down explains why and offers a way out', async () => {
  const body = { error: { code: 'cluster_unreachable', message: 'Nothing is listening there.' } }
  startServer([cluster()], { 'GET /clusters/c1/status': { status: 502, body } })
  open('/c/c1/topics')
  await screen.findByRole('heading', { name: "Can't connect to Local" })
  screen.getByText('Nothing is listening there.')
  screen.getByRole('button', { name: 'Try again' })
  screen.getByRole('link', { name: 'Edit connection' })
})

test('saves a color, and shows it with the name', async () => {
  const requests = startServer([cluster({ name: 'Prod', readOnly: true })])
  open('/clusters/c1/edit')
  await userEvent.selectOptions(await screen.findByLabelText('Color'), 'red')
  await click('Save changes')
  await waitFor(() => expect(requests.find((r) => r.route === 'PUT /clusters/c1')?.body?.color).toBe('red'))
  const trigger = await screen.findByRole('button', { name: 'Cluster: Prod, read-only' })
  await waitFor(() => expect(trigger.querySelector('[data-color=red]')).not.toBeNull())
})

test('saves a Schema Registry and keeps its password', async () => {
  const user = userEvent.setup()
  const registry = { url: 'https://sr', username: 'me', hasPassword: true }
  const requests = startServer([cluster({ schemaRegistry: registry })], {
    'POST /clusters/test': { body: { clusterId: 'k', brokers: 1, warnings: [], schemaRegistry: true } },
  })
  render(
    <MemoryRouter initialEntries={['/clusters/c1/edit']}>
      <App />
    </MemoryRouter>,
  )
  const url = await screen.findByLabelText('Schema Registry')
  await user.click(screen.getByRole('button', { name: 'Test connection' }))
  await screen.findByText('Connected. The cluster has 1 broker. The Schema Registry works too.')
  expect(requests.at(-1)!.body.schemaRegistry).toEqual({ url: 'https://sr', username: 'me' })
  await user.clear(url)
  expect(screen.queryByLabelText('Registry password')).toBeNull()
  await user.type(url, 'http://other')
  screen.getByText('With http, the password is sent unencrypted over the network.')
})
