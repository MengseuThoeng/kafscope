import { render, screen, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { MemoryRouter } from 'react-router'
import { afterEach, expect, test, vi } from 'vitest'
import { App } from '@/app'
import { cluster, startServer } from '@/test-server'
import type { Rule, RulePage } from './api'

afterEach(() => vi.unstubAllGlobals())

const rule = (over: Partial<Rule> = {}): Rule => ({
  principal: 'User:app',
  allow: true,
  resource: 'TOPIC',
  name: 'orders',
  pattern: 'LITERAL',
  host: '*',
  operations: ['READ', 'DESCRIBE_CONFIGS'],
  ...over,
})
const page = (rules: Rule[], over: Partial<RulePage> = {}) => ({
  body: { off: false, rules, total: rules.length, page: 1, pageSize: 50, ...over },
})
const list = 'GET /clusters/c1/acls?sort=principal&page=1'
const any = 'GET /clusters/c1/acls?pageSize=1'
const check = 'POST /clusters/c1/acls/check'
const open = (at: string) =>
  render(
    <MemoryRouter initialEntries={[at]}>
      <App />
    </MemoryRouter>,
  )

test('lists rules in words and removes one operation', async () => {
  const user = userEvent.setup()
  const rules = [
    rule(),
    rule({ principal: 'User:*', allow: false, resource: 'GROUP', name: 'tmp-', pattern: 'PREFIXED', host: '10.0.0.7', operations: ['ALL'] }),
    rule({ principal: 'User:new', operations: ['UNKNOWN'] }),
  ]
  const requests = startServer([cluster()], {
    [list]: page(rules),
    [any]: page(rules.slice(0, 1)),
    [check]: { body: { total: 1, existing: 1, warnings: ['These are the last permissions.'] } },
    'DELETE /clusters/c1/acls': { status: 204 },
  })
  open('/c/c1/acls')
  await screen.findByText('3 rules')
  const rows = screen.getAllByRole('row')
  expect(rows[1]!.textContent).toBe('appAllowRead, Describe configsTopic ordersAny')
  expect(rows[2]!.textContent).toBe('EveryoneDenyEverythingConsumer group starting with tmp-10.0.0.7')
  expect(screen.queryByRole('button', { name: 'Remove rule for new' })).toBeNull()

  await user.click(screen.getByRole('button', { name: 'Remove rule for app' }))
  const dialog = within(screen.getByRole('dialog'))
  await dialog.findByText('These are the last permissions.')
  await user.click(dialog.getByLabelText('Describe configs'))
  await vi.waitFor(() => expect(dialog.getByRole<HTMLButtonElement>('button', { name: 'Remove' }).disabled).toBe(false))
  await user.click(dialog.getByRole('button', { name: 'Remove' }))
  expect(requests.find((r) => r.route.startsWith('DELETE'))!.body).toEqual({ rules: [rule({ operations: ['READ'] })] })
  await vi.waitFor(() => expect(screen.queryByRole('dialog')).toBeNull())
})

test('adds permissions for a consumer after a review', async () => {
  const user = userEvent.setup()
  const requests = startServer([cluster()], {
    [list]: page([]),
    [any]: page([]),
    [check]: { body: { total: 2, existing: 1, warnings: ['This shuts out everyone else.'] } },
    'POST /clusters/c1/acls': { status: 204 },
  })
  open('/c/c1/acls')
  await screen.findByText('There are no ACLs yet')
  await user.click(await screen.findByRole('button', { name: 'Add permissions' }))
  await user.type(screen.getByLabelText('User'), 'app')
  await user.type(screen.getByLabelText('Topic'), 'orders')
  await user.type(screen.getByLabelText('Consumer group'), 'app-')
  await user.selectOptions(screen.getByLabelText('Match for consumer group'), 'Starts with')
  await user.click(screen.getByRole('button', { name: 'Review' }))
  await screen.findByText('This shuts out everyone else.')
  screen.getByText('1 operation of 2 exist already and stay as they are.')
  const rules = [
    rule({ operations: ['READ'] }),
    rule({ resource: 'GROUP', name: 'app-', pattern: 'PREFIXED', operations: ['READ'] }),
  ]
  expect(requests.find((r) => r.route === check)!.body).toEqual({ rules, remove: false })
  expect(requests.some((r) => r.route === 'POST /clusters/c1/acls')).toBe(false)
  await user.click(screen.getByRole('button', { name: 'Back' }))
  expect(screen.getByLabelText<HTMLInputElement>('User').value).toBe('app')
  await user.click(screen.getByRole('button', { name: 'Review' }))
  await user.click(within(await screen.findByRole('dialog')).getByRole('button', { name: 'Add permissions' }))
  await vi.waitFor(() => expect(requests.find((r) => r.route === 'POST /clusters/c1/acls')!.body).toEqual({ rules }))
})

test('shows mistakes at the field', async () => {
  const user = userEvent.setup()
  const requests = startServer([cluster()], {
    [list]: page([]),
    [any]: page([]),
    [check]: { status: 400, body: { error: { code: 'invalid_input', message: 'Enter one IP address.', field: 'host' } } },
  })
  open('/c/c1/acls')
  await user.click(await screen.findByRole('button', { name: 'Add permissions' }))
  await user.type(screen.getByLabelText('User'), 'Group:ops')
  await user.selectOptions(screen.getByLabelText('May do'), 'Something else')
  await user.selectOptions(screen.getByLabelText('Access'), 'Deny')
  await user.click(screen.getByLabelText('Read'))
  await user.click(screen.getByLabelText('Alter'))
  await user.selectOptions(screen.getByLabelText('On'), 'Cluster')
  await user.click(screen.getByLabelText('Alter configs'))
  await user.click(screen.getByRole('button', { name: 'Review' }))
  await screen.findByText('Enter one IP address.')
  expect(screen.getByLabelText('From address').getAttribute('aria-invalid')).toBe('true')
  expect(requests.find((r) => r.route === check)!.body.rules).toEqual([
    rule({ principal: 'Group:ops', allow: false, resource: 'CLUSTER', name: 'kafka-cluster', operations: ['ALTER', 'ALTER_CONFIGS'] }),
  ])
})

test('explains a cluster without permissions', async () => {
  startServer([cluster()], { [list]: page([], { off: true }), [any]: page([], { off: true }) })
  open('/c/c1/acls')
  await screen.findByText('This cluster does not check permissions')
  expect(screen.queryByRole('button', { name: 'Add permissions' })).toBeNull()
})

test('shows what counts for a topic, and hides changes from editors', async () => {
  startServer([cluster()], {
    'GET /session': { body: { login: true, user: { id: 'u', name: 'ed', role: 'editor', clusters: {} } } },
    [any]: page([rule()]),
    'GET /clusters/c1/acls?resource=TOPIC&name=orders&pageSize=200': page([rule(), rule({ principal: 'User:all', name: '*' })]),
  })
  open('/c/c1/topics/orders?tab=acls')
  await screen.findByText('Every topic')
  expect(screen.queryByRole('button', { name: /Add permissions|Remove rule/ })).toBeNull()
})
