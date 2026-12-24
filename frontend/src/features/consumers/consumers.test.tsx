import { render, screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { MemoryRouter } from 'react-router'
import { afterEach, expect, test, vi } from 'vitest'
import { App } from '@/app'
import { cluster, group, groupDetails, groupPage, startServer } from '@/test-server'

afterEach(() => vi.unstubAllGlobals())

const open = (path: string) =>
  render(
    <MemoryRouter initialEntries={[path]}>
      <App />
    </MemoryRouter>,
  )

const idle = groupDetails({ state: 'Empty', members: 0, memberList: [] })

test('lists groups with their state and lag, sorted on the server', async () => {
  const user = userEvent.setup()
  const requests = startServer([cluster()], {
    'GET /clusters/c1/groups?sort=name&page=1': {
      body: groupPage([
        group(),
        group({ name: 'audit', state: 'Empty', members: 0, lag: null, topics: [] }),
        group({ name: 'broken', error: 'The coordinator is loading. Try again in a moment.' }),
      ]),
    },
  })
  open('/c/c1/consumers')
  const row = (name: string) => within(screen.getByText(name).closest('tr')!)
  await screen.findByText('audit')
  row('billing').getByText('Active')
  row('billing').getByText('12')
  row('audit').getByText('No members')
  row('audit').getByText('None yet')
  row('audit').getByText('Unknown')
  row('broken').getByText("Can't read")

  await user.click(screen.getByRole('button', { name: 'Lag' }))
  await waitFor(() => expect(requests.at(-1)!.route).toBe('GET /clusters/c1/groups?sort=-lag&page=1'))
  await user.keyboard('/bill')
  await waitFor(() => expect(requests.at(-1)!.route).toBe('GET /clusters/c1/groups?search=bill&sort=-lag&page=1'))
})

test('shows lag by partition and the members, and no changes while consumers run', async () => {
  const user = userEvent.setup()
  startServer([cluster()])
  open('/c/c1/consumers/billing')
  const partition0 = (await screen.findByRole('cell', { name: '90' })).closest('tr')!
  within(partition0).getByText('10')
  within(partition0).getByText('billing-app')
  const partition1 = screen.getByText('None').closest('tr')!
  expect(within(partition1).getAllByRole('cell').map((c) => c.textContent)).toEqual(['1', '2', 'None', '2', 'billing-app on 10.0.0.7'])
  screen.getByText('12 messages behind, over 2 partitions')
  screen.getByText('Classic, range')
  screen.getByText(/stop its consumers first/)
  expect(screen.queryByRole('button', { name: /Reset|Delete/ })).toBeNull()

  await user.click(screen.getByRole('link', { name: 'Members (1)' }))
  within(screen.getByText('billing-app').closest('tr')!).getByText('10.0.0.7')
  screen.getByText('0, 1')
})

test('resets offsets after a preview and the typed name', async () => {
  const user = userEvent.setup()
  const changes = [
    { topic: 'orders', partition: 0, current: 90, new: 5, clamped: false },
    { topic: 'orders', partition: 1, current: null, new: 2, clamped: true },
    { topic: 'orders', partition: 2, current: 7, new: 7, clamped: false },
  ]
  const requests = startServer([cluster()], {
    'GET /clusters/c1/groups/billing': { body: idle },
    'POST /clusters/c1/groups/billing/reset/preview': { body: { changes } },
    'POST /clusters/c1/groups/billing/reset': { body: { changes } },
  })
  open('/c/c1/consumers/billing')
  await user.click(await screen.findByRole('button', { name: 'Reset offsets' }))
  const dialog = within(screen.getByRole('dialog'))
  await user.selectOptions(dialog.getByLabelText('Topic'), 'orders')
  await user.selectOptions(dialog.getByLabelText('Move to'), 'offset')
  await user.type(dialog.getByLabelText('Offset'), '5')
  await user.click(dialog.getByRole('button', { name: 'Preview changes' }))
  await dialog.findByText(/Moves 2 partitions. The group will read 85 messages again. Some offsets did not exist, so they move to the nearest one that does. 1 other partition stays where it is./)
  expect(requests.at(-1)).toEqual({
    route: 'POST /clusters/c1/groups/billing/reset/preview',
    body: { topic: 'orders', to: 'offset', offset: 5 },
  })

  // A change to the form needs a new preview.
  await user.type(dialog.getByLabelText('Offset'), '0')
  expect(dialog.queryByText(/Moves 2 partitions/)).toBeNull()
  await user.click(dialog.getByRole('button', { name: 'Preview changes' }))
  const reset = await dialog.findByRole<HTMLButtonElement>('button', { name: 'Reset offsets' })
  await user.type(dialog.getByLabelText('Type the group name to confirm'), 'billin')
  expect(reset.disabled).toBe(true)
  await user.type(dialog.getByLabelText('Type the group name to confirm'), 'g{Enter}')
  await screen.findByText(/Moved the offsets of 2 partitions/)
  expect(requests.find((r) => r.route === 'POST /clusters/c1/groups/billing/reset')!.body).toEqual({
    topic: 'orders',
    to: 'offset',
    offset: 50,
    confirm: 'billing',
  })
  expect(screen.queryByRole('dialog')).toBeNull()
})

test('opens a group from anywhere in its row', async () => {
  startServer([cluster()])
  open('/c/c1/consumers')
  await userEvent.click(within((await screen.findByText('billing')).closest('tr')!).getByText('Active'))
  await screen.findByRole('heading', { level: 1, name: 'billing' })
})

test('shows its own error for a missing reset value', async () => {
  const user = userEvent.setup()
  const requests = startServer([cluster()], { 'GET /clusters/c1/groups/billing': { body: idle } })
  open('/c/c1/consumers/billing')
  await user.click(await screen.findByRole('button', { name: 'Reset offsets' }))
  await user.selectOptions(screen.getByLabelText('Move to'), 'offset')
  await user.click(screen.getByRole('button', { name: 'Preview changes' }))
  screen.getByText('Enter a whole number, 0 or more.')
  expect(document.activeElement).toBe(screen.getByLabelText('Offset'))
  expect(requests.some((r) => r.route.startsWith('POST'))).toBe(false)
  await user.type(screen.getByLabelText('Offset'), '5')
  expect(screen.queryByText('Enter a whole number, 0 or more.')).toBeNull()
})

test('shows why a reset was refused', async () => {
  const user = userEvent.setup()
  startServer([cluster()], {
    'GET /clusters/c1/groups/billing': { body: idle },
    'POST /clusters/c1/groups/billing/reset/preview': {
      status: 400,
      body: { error: { code: 'invalid_input', message: 'The topic orders has no partition 9, or does not exist.' } },
    },
  })
  open('/c/c1/consumers/billing')
  await user.click(await screen.findByRole('button', { name: 'Reset offsets' }))
  await user.click(screen.getByRole('button', { name: 'Preview changes' }))
  await screen.findByText('The topic orders has no partition 9, or does not exist.')
})

test('deletes a group without members after its name is typed', async () => {
  const user = userEvent.setup()
  const requests = startServer([cluster()], {
    'GET /clusters/c1/groups/billing': { body: idle },
    'DELETE /clusters/c1/groups/billing': { status: 204 },
  })
  open('/c/c1/consumers/billing')
  await user.click(await screen.findByRole('button', { name: 'Delete group' }))
  const dialog = within(screen.getByRole('alertdialog'))
  await user.type(dialog.getByLabelText('Type the name to confirm'), 'billing')
  await user.click(dialog.getByRole('button', { name: 'Delete group' }))
  await screen.findByRole('heading', { name: 'Consumers' })
  expect(requests.find((r) => r.route.startsWith('DELETE'))!.body).toEqual({ confirm: 'billing' })
})

test('offers no changes on read-only clusters', async () => {
  startServer([cluster({ readOnly: true })], { 'GET /clusters/c1/groups/billing': { body: idle } })
  open('/c/c1/consumers/billing')
  await screen.findByText('Read-only cluster')
  expect(screen.queryByRole('button', { name: /Reset|Delete/ })).toBeNull()
})

test('lists the groups that read a topic', async () => {
  const requests = startServer([cluster()])
  open('/c/c1/topics/orders?tab=consumers')
  const row = (await screen.findByText('billing')).closest('tr')!
  within(row).getByText('12')
  expect(requests.at(-1)!.route).toBe('GET /clusters/c1/groups?topic=orders&sort=-lag&pageSize=200')
})
