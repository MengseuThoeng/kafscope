import { render, screen, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { MemoryRouter } from 'react-router'
import { afterEach, expect, test, vi } from 'vitest'
import { App } from '@/app'
import { broker, cluster, overview, startServer } from '@/test-server'

afterEach(() => vi.unstubAllGlobals())

const open = (path: string) =>
  render(
    <MemoryRouter initialEntries={[path]}>
      <App />
    </MemoryRouter>,
  )
const rowOf = async (text: string | RegExp) => (await screen.findByText(text)).closest('tr')!

test('shows a healthy cluster', async () => {
  startServer([cluster()])
  open('/c/c1/brokers')
  await screen.findByRole('heading', { name: 'All partitions are in sync' })
  const row = await rowOf('Broker 1')
  within(row).getByText('Controller')
  within(row).getByText('1.5 KB')
  expect(screen.queryByText('Affected partitions')).toBeNull()
  expect(screen.queryByText('Rack')).toBeNull()
})

test('does not call an empty cluster in sync', async () => {
  startServer([cluster()], { 'GET /clusters/c1/overview': { body: overview({ topics: 0, internalTopics: 0, partitions: 0 }) } })
  open('/c/c1/brokers')
  await screen.findByRole('heading', { name: 'No partitions yet' })
  expect(screen.queryByText(/in sync/)).toBeNull()
})

test('opens a broker from anywhere in its row, unless it is offline', async () => {
  startServer([cluster()], { 'GET /clusters/c1/brokers': { body: [broker(), broker({ id: 2, online: false, address: '' })] } })
  open('/c/c1/brokers')
  await userEvent.click(within(await rowOf('Broker 2')).getByText('Offline'))
  screen.getByRole('heading', { level: 1, name: 'Brokers' })
  await userEvent.click(within(await rowOf('Broker 1')).getByText('kafka:9092'))
  await screen.findByRole('heading', { level: 1, name: 'Broker 1' })
})

test('shows offline brokers and the partitions they affect', async () => {
  startServer([cluster()], {
    'GET /clusters/c1/overview': {
      body: overview({
        health: 'critical',
        offlinePartitions: 1,
        underReplicated: 1,
        problems: [
          { topic: 'logs', partition: 0, leader: null, replicas: [2], inSync: [] },
          { topic: 'orders', partition: 3, leader: 1, replicas: [1, 2], inSync: [1] },
        ],
      }),
    },
    'GET /clusters/c1/brokers': {
      body: [broker({ rack: 'a' }), broker({ id: 2, online: false, address: '', version: '', sizeBytes: null })],
    },
  })
  open('/c/c1/brokers')
  await screen.findByRole('heading', { name: '1 partition is offline' })
  screen.getByRole('columnheader', { name: 'Rack' })

  const down = screen.getByText('Broker 2', { selector: 'span' }).closest('tr')!
  within(down).getByText('Offline')
  expect(within(down).queryByRole('link')).toBeNull()

  const orders = await rowOf('orders')
  within(orders).getByText('1 of 2')
  within(orders).getByText('Broker 2')
  within(await rowOf('logs')).getByText('Offline')
})

test('broker settings can be searched and filtered', async () => {
  startServer([cluster()])
  open('/c/c1/brokers')
  await userEvent.click(await screen.findByRole('link', { name: 'Broker 1' }))
  await screen.findByRole('heading', { level: 1, name: 'Broker 1' })

  await screen.findByText('Hidden by Kafka')
  await userEvent.click(screen.getByLabelText('Only settings changed from the default'))
  screen.getByRole('cell', { name: 'log.dirs' })
  expect(screen.queryByRole('cell', { name: 'log.retention.hours' })).toBeNull()
  await userEvent.click(screen.getByLabelText('Only settings changed from the default'))
  await userEvent.type(screen.getByLabelText('Search settings'), '168')
  screen.getByRole('cell', { name: 'log.retention.hours' })
  expect(screen.queryByRole('cell', { name: 'log.dirs' })).toBeNull()
})

test('explains when the state cannot be read', async () => {
  const body = { error: { code: 'kafka_error', message: "This cluster's user is not allowed to do that." } }
  startServer([cluster()], { 'GET /clusters/c1/overview': { status: 502, body } })
  open('/c/c1/brokers')
  await screen.findByRole('heading', { name: "Can't read the cluster state" })
  screen.getByText(body.error.message)
  screen.getByRole('button', { name: 'Try again' })
})
