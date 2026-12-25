import { render, screen, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { MemoryRouter } from 'react-router'
import { afterEach, expect, test, vi } from 'vitest'
import { App } from '@/app'
import { lagTicks, segments, timeTicks } from '@/features/consumers/lag-chart'
import { cluster, startServer } from '@/test-server'
import { covers, type Alert, type Alerts } from './api'

afterEach(() => vi.unstubAllGlobals())

const open = (at: string) =>
  render(
    <MemoryRouter initialEntries={[at]}>
      <App />
    </MemoryRouter>,
  )
const alert = (over: Partial<Alert> = {}): Alert => ({
  id: 1,
  rule: 'r1',
  group: 'billing',
  limit: 1000,
  minutes: 5,
  lag: 4000,
  peak: 9000,
  started: '2026-12-25T10:00:00Z',
  ended: null,
  ...over,
})
const alerts = (over: Partial<Alerts> = {}): Alerts => ({
  off: false,
  problem: '',
  rules: [{ id: 'r1', group: 'bill*', lag: 1000, minutes: 5 }],
  firing: [alert()],
  past: [alert({ id: 2, group: 'shipping', ended: '2026-12-25T11:00:00Z' })],
  ...over,
})

test('shows firing alerts, also in the navigation', async () => {
  startServer([cluster()], { 'GET /clusters/c1/alerts': { body: alerts() } })
  open('/c/c1/alerts')
  const firing = within(await screen.findByRole('region', { name: 'Firing now' }))
  firing.getByRole('link', { name: 'billing' })
  firing.getByText('4,000')
  within(screen.getByRole('region', { name: 'Ended' })).getByRole('link', { name: 'shipping' })
  expect(screen.getAllByText('More than 1,000 messages behind for 5 minutes')).toHaveLength(3)
  screen.getByRole('link', { name: 'Alerts, 1 firing' })
})

test('adds, edits and removes an alert', async () => {
  const user = userEvent.setup()
  const requests = startServer([cluster()], {
    'GET /clusters/c1/alerts': { body: alerts() },
    'POST /clusters/c1/alerts': { status: 400, body: { error: { code: 'invalid_input', field: 'group', message: 'Enter a group name.' } } },
    'PUT /clusters/c1/alerts/r1': { body: {} },
    'DELETE /clusters/c1/alerts/r1': { status: 204 },
  })
  open('/c/c1/alerts')
  await user.click(await screen.findByRole('button', { name: 'Edit the alert for bill*' }))
  const minutes = screen.getByLabelText('For this many minutes')
  await user.clear(minutes)
  await user.click(screen.getByRole('button', { name: 'Save changes' }))
  screen.getByText('Use a whole number, 0 or more.')
  await user.type(minutes, '0{Enter}')
  await user.click(await screen.findByRole('button', { name: 'Add alert' }))
  await user.click(within(screen.getByRole('dialog')).getByRole('button', { name: 'Add alert' }))
  await screen.findByText('Enter a group name.')
  await user.click(screen.getByRole('button', { name: 'Cancel' }))
  await user.click(screen.getByRole('button', { name: 'Remove the alert for bill*' }))
  await user.click(screen.getByRole('button', { name: 'Remove alert' }))
  expect(requests.find((r) => r.route.startsWith('PUT'))!.body).toEqual({ group: 'bill*', lag: 1000, minutes: 0 })
  expect(requests.some((r) => r.route === 'DELETE /clusters/c1/alerts/r1')).toBe(true)
})

test('sets up and tests notifications', async () => {
  const user = userEvent.setup()
  const requests = startServer([cluster()], {
    'POST /notifications/test': { status: 502, body: { error: { code: 'not_sent', message: 'x.example answered 404 Not Found.' } } },
    'PUT /notifications': { status: 204 },
  })
  open('/c/c1/alerts')
  await user.click(await screen.findByRole('button', { name: 'Set up notifications' }))
  await user.selectOptions(screen.getByLabelText('Format'), 'discord')
  await user.type(screen.getByLabelText('Webhook address'), 'https://x.example/hook')
  await user.click(screen.getByRole('button', { name: 'Send a test' }))
  await screen.findByText('x.example answered 404 Not Found.')
  await user.click(screen.getByRole('button', { name: 'Save' }))
  expect(requests.find((r) => r.route === 'PUT /notifications')!.body).toEqual({ url: 'https://x.example/hook', format: 'discord' })
})

test('viewers see alerts but can not change them', async () => {
  startServer([cluster()], {
    'GET /session': { body: { login: true, user: { id: 'u', name: 'bob', role: 'viewer' } } },
    'GET /clusters/c1/alerts': { body: alerts({ problem: 'Kafka is down.' }) },
  })
  open('/c/c1/alerts')
  await screen.findByText(/no new alert can fire. Kafka is down./)
  expect(screen.queryByRole('button', { name: /alert|notifications/i })).toBeNull()
})

test('a group shows its lag over time, as a chart and a table', async () => {
  const user = userEvent.setup()
  const from = Date.parse('2026-12-25T10:00:00Z')
  const history = {
    days: 7,
    from,
    to: from + 6 * 3_600_000,
    step: 60_000,
    points: [
      [from + 60_000, 5],
      [from + 120_000, 1200],
    ],
    topics: ['audit', 'orders'],
  }
  const requests = startServer([cluster()], {
    'GET /clusters/c1/alerts': { body: alerts() },
    'GET /clusters/c1/groups/billing/lag?hours=6': { body: history },
    'GET /clusters/c1/groups/billing/lag?hours=6&topic=audit': { body: { ...history, points: [] } },
  })
  open('/c/c1/consumers/billing')
  await screen.findByRole('img', { name: 'Lag over time. The highest is 1,200, the latest 1,200.' })
  screen.getByText('Alert above 1,000')
  screen.getByText(/Over the limit since/)
  await user.keyboard('{Tab}')
  await user.click(screen.getByRole('button', { name: 'Show table' }))
  screen.getByRole('cell', { name: '1,200' })
  await user.selectOptions(screen.getByLabelText('Topic'), 'audit')
  await screen.findByText(/There is no lag recorded for this time/)
  expect(requests.some((r) => r.route.endsWith('&topic=audit'))).toBe(true)
  await user.click(screen.getByRole('button', { name: 'Add alert' }))
  expect(within(screen.getByRole('dialog')).getByLabelText<HTMLInputElement>('Consumer group').value).toBe('billing')
})

test('the axes use round numbers, and gaps split the line', () => {
  expect(lagTicks(0)).toEqual([0, 1])
  expect(lagTicks(3)).toEqual([0, 1, 2, 3])
  expect(lagTicks(1200)).toEqual([0, 500, 1000, 1500])
  expect(lagTicks(99_999).at(-1)).toBe(100_000)
  const day = 86_400_000
  const ticks = timeTicks(1_800_000_000_000, 1_800_000_000_000 + 7 * day, 8)
  expect(ticks).toHaveLength(7)
  expect(new Date(ticks[0]!.time).getHours()).toBe(0)
  expect(segments([[0, 1], [60, 1], [240, 1]], 60)).toHaveLength(2)
})

test('a star in a rule stands for any text', () => {
  const rule = (group: string) => ({ id: 'r', group, lag: 1, minutes: 1 })
  expect(covers(rule('bill*'), 'billing')).toBe(true)
  expect(covers(rule('*'), 'x')).toBe(true)
  expect(covers(rule('a.c'), 'abc')).toBe(false)
  expect(covers(rule('billing'), 'billing-2')).toBe(false)
})
