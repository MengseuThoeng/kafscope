import { render, screen, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { MemoryRouter } from 'react-router'
import { afterEach, expect, test, vi } from 'vitest'
import { App } from '@/app'
import { cluster, startServer } from '@/test-server'
import type { Role } from './api'

afterEach(() => vi.unstubAllGlobals())

const as = (role: Role, clusters: Record<string, Role> = {}) => ({
  'GET /session': { body: { login: true, user: { id: 'u1', name: 'ann', role, clusters } } },
})
const signedOut = { 'GET /session': { body: { login: true, user: null } } }
const open = (at: string) =>
  render(
    <MemoryRouter initialEntries={[at]}>
      <App />
    </MemoryRouter>,
  )

test('asks to sign in, and then opens the page from the address', async () => {
  const user = userEvent.setup()
  const replies: Parameters<typeof startServer>[1] = {
    ...signedOut,
    'POST /session': { status: 403, body: { error: { code: 'wrong_login', message: 'The username or password is wrong.' } } },
  }
  const requests = startServer([cluster()], replies)
  open('/c/c1/topics')
  await user.type(await screen.findByLabelText('Username'), 'ann')
  await user.type(screen.getByLabelText('Password'), 'wrong{Enter}')
  await screen.findByText('The username or password is wrong.')
  expect(requests.some((r) => r.route.includes('/clusters'))).toBe(false)

  replies['POST /session'] = as('admin')['GET /session']
  await user.type(screen.getByLabelText('Password'), 'right{Enter}')
  await screen.findByRole('heading', { level: 1, name: 'Topics' })
  await screen.findByRole('button', { name: 'Account: ann' })
})

test('goes back to signing in when the session ends', async () => {
  startServer([cluster()], {
    ...as('admin'),
    'GET /clusters': { status: 401, body: { error: { code: 'signed_out', message: 'Sign in to continue.' } } },
  })
  open('/clusters')
  await screen.findByRole('heading', { name: 'Sign in to Kafscope' })
})

test('sets up login with the first admin', async () => {
  const user = userEvent.setup()
  const requests = startServer([cluster()], {
    'POST /setup': as('admin')['GET /session'],
    'GET /users': { body: [{ id: 'u1', name: 'ann', role: 'admin', lastSeen: null }] },
  })
  open('/clusters')
  await user.click(await screen.findByRole('button', { name: 'Login and audit log' }))
  await user.click(await screen.findByRole('menuitem', { name: 'Set up login' }))
  await user.type(await screen.findByLabelText('Username'), 'ann')
  await user.type(screen.getByLabelText('New password'), 'long enough password')
  await user.type(screen.getByLabelText('Repeat the new password'), 'something else')
  await user.click(screen.getByRole('button', { name: 'Turn on login' }))
  screen.getByText('This is not the same password.')
  expect(requests.some((r) => r.route === 'POST /setup')).toBe(false)
  await user.clear(screen.getByLabelText('Repeat the new password'))
  await user.type(screen.getByLabelText('Repeat the new password'), 'long enough password{Enter}')
  await screen.findByRole('heading', { level: 1, name: 'Users' })
  expect(requests.find((r) => r.route === 'POST /setup')!.body).toEqual({ username: 'ann', password: 'long enough password' })
})

test('viewers see no actions, and admin pages stay closed', async () => {
  startServer([cluster()], as('viewer'))
  const { unmount } = open('/c/c1/topics/orders')
  await screen.findByRole('link', { name: 'Settings' })
  expect(screen.queryByRole('button', { name: /Purge|Delete|Add partitions|Send/ })).toBeNull()
  unmount()

  const second = open('/clusters')
  await screen.findByRole('link', { name: 'Local' })
  expect(screen.queryByRole('link', { name: 'Add cluster' })).toBeNull()
  expect(screen.queryByRole('link', { name: 'Edit Local' })).toBeNull()
  second.unmount()

  open('/audit')
  await screen.findByText('Only admins can open this page')
})

test('editors change topics but not connections', async () => {
  startServer([cluster()], as('editor'))
  const { unmount } = open('/c/c1/topics/orders')
  await screen.findByRole('button', { name: 'Purge messages' })
  unmount()
  open('/clusters')
  await screen.findByRole('link', { name: 'Local' })
  expect(screen.queryByRole('link', { name: 'Edit Local' })).toBeNull()
})

test('the role on a cluster decides what is offered there', async () => {
  const both = [cluster(), cluster({ id: 'c2', name: 'Prod' })]
  startServer(both, as('viewer', { c1: 'editor' }))
  const first = open('/c/c1/topics')
  await screen.findByRole('button', { name: 'Create topic' })
  first.unmount()

  startServer(both, as('editor', { c2: 'viewer' }))
  const second = open('/c/c2/topics')
  await screen.findByRole('link', { name: 'orders' })
  expect(screen.queryByRole('button', { name: 'Create topic' })).toBeNull()
  second.unmount()
  const third = open('/c/c2/alerts')
  await screen.findByText(/That takes an editor/)
  expect(screen.queryByRole('button', { name: 'Add alert' })).toBeNull()
  third.unmount()

  startServer([], as('none'))
  open('/clusters')
  await screen.findByText('There are no clusters for you yet')
})

test('gives a user another role on one cluster', async () => {
  const user = userEvent.setup()
  const bob = { id: 'u2', name: 'bob', role: 'viewer', clusters: { c1: 'editor', gone: 'none' }, lastSeen: null }
  const requests = startServer([cluster(), cluster({ id: 'c2', name: 'Prod' })], {
    ...as('admin'),
    'GET /users': { body: [bob] },
    'PATCH /users/u2': { body: {} },
  })
  open('/users')
  await screen.findByText('Local: Editor')
  await user.click(screen.getByRole('button', { name: 'Edit bob' }))
  await user.selectOptions(await screen.findByLabelText('Role on Local'), '')
  await user.selectOptions(screen.getByLabelText('Role on Prod'), 'No access')
  await user.click(screen.getByRole('button', { name: 'Save changes' }))
  expect(requests.find((r) => r.route === 'PATCH /users/u2')!.body).toEqual({
    role: 'viewer',
    clusters: { c2: 'none', gone: 'none' },
  })

  await user.click(await screen.findByRole('button', { name: 'Edit bob' }))
  await user.selectOptions(screen.getByLabelText('Role'), 'admin')
  expect(screen.queryByLabelText('Role on Local')).toBeNull()
})

test('adds and edits users', async () => {
  const user = userEvent.setup()
  const requests = startServer([cluster()], {
    ...as('admin'),
    'GET /users': {
      body: [
        { id: 'u1', name: 'ann', role: 'admin', lastSeen: '2026-12-25T10:00:00Z' },
        { id: 'u2', name: 'bob', role: 'viewer', lastSeen: null },
      ],
    },
    'POST /users': { status: 400, body: { error: { code: 'invalid_input', message: 'Enter a username.', field: 'username' } } },
    'PATCH /users/u2': { body: {} },
    'DELETE /users/u2': { status: 204 },
  })
  open('/users')
  await user.click(await screen.findByRole('button', { name: 'Edit bob' }))
  await user.selectOptions(screen.getByLabelText('Role'), 'editor')
  await user.click(screen.getByRole('button', { name: 'Save changes' }))
  await user.click(await screen.findByRole('button', { name: 'Add user' }))
  const dialog = within(screen.getByRole('dialog'))
  await user.click(dialog.getByRole('button', { name: 'Generate' }))
  await user.click(dialog.getByRole('button', { name: 'Add user' }))
  await dialog.findByText('Enter a username.')
  expect(requests.find((r) => r.route === 'PATCH /users/u2')!.body).toEqual({ role: 'editor', clusters: {} })
  expect(requests.find((r) => r.route === 'POST /users')!.body.password).toMatch(/^([a-z2-9]{5}-){3}[a-z2-9]{5}$/)
  await user.click(dialog.getByRole('button', { name: 'Cancel' }))

  expect(screen.getByRole<HTMLButtonElement>('button', { name: 'Remove ann' }).disabled).toBe(true)
  await user.click(screen.getByRole('button', { name: 'Remove bob' }))
  await user.click(screen.getByRole('button', { name: 'Remove user' }))
  expect(requests.some((r) => r.route === 'DELETE /users/u2')).toBe(true)
})

test('shows the audit log in words', async () => {
  startServer([cluster()], {
    'GET /audit?page=1': {
      body: {
        total: 2,
        page: 1,
        pageSize: 50,
        events: [
          { id: 2, time: '2026-12-25T10:00:00Z', user: 'ann', action: 'topic.delete', cluster: 'Prod', target: 'orders', details: '', error: 'Prod is read-only.' },
          { id: 1, time: '2026-12-25T09:00:00Z', user: '', action: 'topic.create', cluster: 'Local', target: 'a', details: '3 partitions', error: '' },
        ],
      },
    },
  })
  open('/audit')
  await screen.findByText('Delete topic')
  screen.getByText('Failed: Prod is read-only.')
  screen.getByText('Login off')
  screen.getByText('2 entries')
})

test('offers single sign-on, and says what went wrong', async () => {
  const session = { login: true, user: null, sso: { name: 'Acme', groups: true }, password: false }
  startServer([cluster()], { 'GET /session': { body: session } })
  const first = open('/c/c1/topics?search=a')
  const link = await screen.findByRole('link', { name: 'Sign in with Acme' })
  expect(link.getAttribute('href')).toBe('/api/v1/session/sso?to=%2Fc%2Fc1%2Ftopics%3Fsearch%3Da')
  expect(screen.queryByLabelText('Password')).toBeNull()
  first.unmount()

  startServer([cluster()], { 'GET /session': { body: { ...session, password: true } } })
  open('/?sso=domain')
  await screen.findByText(/Your email address is not allowed here/)
  expect(screen.getByRole('link', { name: 'Sign in with Acme' }).getAttribute('href')).toBe('/api/v1/session/sso?to=%2F')
  screen.getByLabelText('Password')
})

test('users of single sign-on have no password, and a role from their groups', async () => {
  const user = userEvent.setup()
  const me = { id: 'u1', name: 'ann', role: 'admin', clusters: {}, sso: true }
  const requests = startServer([cluster()], {
    'GET /session': { body: { login: true, user: me, sso: { name: 'Acme', groups: true }, password: true } },
    'GET /users': { body: [{ ...me, lastSeen: null }, { ...me, id: 'u2', name: 'bob', role: 'viewer', lastSeen: null }] },
    'PATCH /users/u2': { body: {} },
  })
  open('/users')
  await user.click(await screen.findByRole('button', { name: 'Edit bob' }))
  const dialog = within(screen.getByRole('dialog'))
  expect(dialog.getByLabelText<HTMLSelectElement>('Role').disabled).toBe(true)
  dialog.getByText('Comes from their groups in Acme each time they sign in.')
  expect(dialog.queryByLabelText('New password')).toBeNull()
  await user.selectOptions(await dialog.findByLabelText('Role on Local'), 'Editor')
  await user.click(dialog.getByRole('button', { name: 'Save changes' }))
  expect(requests.find((r) => r.route === 'PATCH /users/u2')!.body).toEqual({ role: 'viewer', clusters: { c1: 'editor' } })
  await vi.waitFor(() => expect(screen.queryByRole('dialog')).toBeNull())
  await user.click(screen.getByRole('button', { name: 'Account: ann' }))
  await screen.findByRole('menuitem', { name: 'Sign out' })
  expect(screen.queryByRole('menuitem', { name: 'Change password' })).toBeNull()
})
