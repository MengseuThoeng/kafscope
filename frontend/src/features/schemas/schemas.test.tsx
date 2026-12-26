import { render, screen, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { MemoryRouter } from 'react-router'
import { afterEach, expect, test, vi } from 'vitest'
import { App } from '@/app'
import { cluster, startServer } from '@/test-server'
import type { SchemaDetails, SchemaVersion } from './api'

afterEach(() => vi.unstubAllGlobals())

const withRegistry = (over = {}) =>
  cluster({ schemaRegistry: { url: 'http://registry:8081', username: '', hasPassword: false }, ...over })
const item = { subject: 'orders-value', type: 'avro', version: 2, schemaId: 7 } as const
const record = (...fields: string[]) =>
  JSON.stringify({ type: 'record', name: 'Order', fields: fields.map((name) => ({ name, type: 'string' })) })
const version = (over: Partial<SchemaVersion> = {}): SchemaVersion => ({ ...item, schema: record('id', 'note'), references: [], ...over })
const details = (over: Partial<SchemaDetails> = {}): SchemaDetails => ({
  subject: 'orders-value',
  versions: [1, 2],
  compatibility: { level: 'BACKWARD', own: false },
  topic: 'orders',
  ...over,
})
const path = '/clusters/c1/schemas/orders-value'
const replies = () => ({
  'GET /clusters/c1/schemas?sort=name&page=1': {
    body: { schemas: [item], total: 1, page: 1, pageSize: 50, compatibility: 'BACKWARD' },
  },
  [`GET ${path}`]: { body: details() },
  [`GET ${path}/versions/1`]: { body: version({ version: 1, schemaId: 3, schema: record('id') }) },
  [`GET ${path}/versions/2`]: { body: version() },
})
const open = (at: string) =>
  render(
    <MemoryRouter initialEntries={[at]}>
      <App />
    </MemoryRouter>,
  )

test('lists schemas and changes the default rule', async () => {
  const user = userEvent.setup()
  const requests = startServer([withRegistry()], {
    ...replies(),
    'PUT /clusters/c1/schema-compatibility': { body: { level: 'FULL', own: false } },
  })
  open('/c/c1/schemas')
  expect((await screen.findByRole('link', { name: 'orders-value' })).getAttribute('href')).toBe('/c/c1/schemas/orders-value')
  screen.getByText('Avro')
  screen.getByText('1 schema')
  within(screen.getByRole('navigation', { name: 'Main' })).getByRole('link', { name: 'Schemas' })
  await user.click(screen.getByRole('button', { name: 'Change the default rule' }))
  await user.selectOptions(screen.getByLabelText('Rule'), 'Full')
  await user.click(screen.getByRole('button', { name: 'Save rule' }))
  expect(requests.find((r) => r.route.startsWith('PUT'))!.body).toEqual({ level: 'FULL' })
})

test('is not in the menu without a registry, and the page explains how to add one', async () => {
  startServer([cluster()])
  open('/c/c1/schemas')
  await screen.findByText('This cluster has no Schema Registry address')
  expect(within(screen.getByRole('navigation', { name: 'Main' })).queryByRole('link', { name: 'Schemas' })).toBeNull()
})

test('shows versions, compares them and deletes one', async () => {
  const user = userEvent.setup()
  const requests = startServer([withRegistry()], { ...replies(), [`DELETE ${path}/versions/1`]: { status: 204 } })
  open('/c/c1/schemas/orders-value')
  await screen.findByText('Schema ID 7')
  screen.getByText(', the default')
  expect(screen.getByRole('link', { name: 'orders' }).getAttribute('href')).toBe('/c/c1/topics/orders')
  await user.selectOptions(screen.getByLabelText('Version'), '1')
  await screen.findByText('Schema ID 3')

  await user.click(screen.getByRole('button', { name: 'Delete this version' }))
  const dialog = within(screen.getByRole('alertdialog'))
  expect(dialog.getByRole<HTMLButtonElement>('button', { name: 'Delete version' }).disabled).toBe(true)
  await user.type(dialog.getByRole('textbox'), 'orders-value')
  await user.click(dialog.getByRole('button', { name: 'Delete version' }))
  expect(requests.find((r) => r.route.startsWith('DELETE'))!.body).toEqual({ confirm: 'orders-value' })

  await user.click(await screen.findByRole('link', { name: 'Compare versions' }))
  await screen.findByText('4 lines added, 0 lines removed')
  expect(screen.queryByText('"type": "record",')).toBeNull()
  await user.click(screen.getAllByRole('button', { name: /unchanged lines/ })[0]!)
  screen.getByText('"type": "record",')
  await user.selectOptions(screen.getByLabelText('From version'), '2')
  await screen.findByText('There is no difference.')
})

test('adds a version only if it fits', async () => {
  const user = userEvent.setup()
  const server: Parameters<typeof startServer>[1] = {
    ...replies(),
    [`POST ${path}/check`]: {
      body: { sameAs: 0, level: 'BACKWARD', compared: [2], conflicts: [{ version: 2, reasons: ['total has no default'] }] },
    },
    [`POST ${path}/versions`]: { status: 201, body: version({ version: 3 }) },
  }
  const requests = startServer([withRegistry()], server)
  open('/c/c1/schemas/orders-value/new-version')
  const text = await screen.findByLabelText<HTMLTextAreaElement>('Schema')
  expect(text.value).toContain('\n  "name": "Order"')
  expect(screen.queryByText('What changes')).toBeNull()
  await user.click(text)
  await user.clear(text)
  await user.paste(record('id', 'note', 'total'))
  screen.getByText('What changes')
  await user.click(screen.getByRole('button', { name: 'Add version' }))
  await screen.findByText('Version 2: total has no default')
  expect(requests.some((r) => r.route === `POST ${path}/versions`)).toBe(false)

  server[`POST ${path}/check`] = { body: { sameAs: 0, level: 'BACKWARD', compared: [2], conflicts: [] } }
  await user.click(screen.getByRole('button', { name: 'Check' }))
  await screen.findByText(/This fits version 2/)
  expect(requests.some((r) => r.route === `POST ${path}/versions`)).toBe(false)
  await user.click(screen.getByRole('button', { name: 'Add version' }))
  await screen.findByRole('heading', { level: 1, name: 'orders-value' })
  expect(requests.find((r) => r.route === `POST ${path}/versions`)!.body).toEqual({
    type: 'avro',
    schema: record('id', 'note', 'total'),
    references: [],
    new: false,
  })
})

test('creates a schema and shows errors at the field', async () => {
  const user = userEvent.setup()
  const requests = startServer([withRegistry()], {
    'POST /clusters/c1/schemas/a%2Fb/versions': {
      status: 400,
      body: { error: { code: 'invalid_input', message: "The Schema Registry can't read this schema.", field: 'schema' } },
    },
  })
  open('/c/c1/new-schema')
  await user.type(await screen.findByLabelText('Name'), 'a/b')
  await user.selectOptions(screen.getByLabelText('Type'), 'Protobuf')
  await user.type(screen.getByLabelText('Schema'), 'message')
  await user.click(screen.getByRole('button', { name: 'Add reference' }))
  await user.type(screen.getByLabelText('Name in this schema'), 'x.proto')
  await user.type(screen.getByLabelText('Schema in the registry'), 'x')
  await user.click(screen.getByRole('button', { name: 'Create schema' }))
  await screen.findByText("The Schema Registry can't read this schema.")
  expect(screen.getByLabelText('Schema').getAttribute('aria-invalid')).toBe('true')
  expect(requests.at(-1)!.body).toEqual({
    type: 'protobuf',
    schema: 'message',
    references: [{ name: 'x.proto', subject: 'x', version: 1 }],
    new: true,
  })
})

test('offers no changes on a read-only cluster', async () => {
  startServer([withRegistry({ readOnly: true })], replies())
  const first = open('/c/c1/schemas/orders-value')
  await screen.findByText('Schema ID 7')
  expect(screen.queryByRole('link', { name: 'Add version' })).toBeNull()
  expect(screen.queryByRole('button', { name: /Delete|Change/ })).toBeNull()
  first.unmount()
  open('/c/c1/new-schema')
  await screen.findByText("You can't change schemas here")
})
