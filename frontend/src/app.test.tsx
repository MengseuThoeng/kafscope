import { render, screen } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { MemoryRouter } from 'react-router'
import { afterEach, beforeEach, expect, test, vi } from 'vitest'
import { App } from './app'
import { cluster, startServer, topic, topicPage } from './test-server'

beforeEach(() => {
  localStorage.clear()
  document.documentElement.classList.add('dark')
  startServer([cluster(), cluster({ id: 'c2', name: 'Prod', readOnly: true })])
})
afterEach(() => vi.unstubAllGlobals())

const open = (path = '/') =>
  render(
    <MemoryRouter initialEntries={[path]}>
      <App />
    </MemoryRouter>,
  )
const heading = (name: string, level = 1) => screen.findByRole('heading', { level, name })
const onCluster = (name: string) => screen.findByRole('button', { name: `Cluster: ${name}` })
const searchBox = () => screen.findByPlaceholderText('Go to a topic, group, schema or page, or run a command')

test('starts on the first cluster and shows the server version', async () => {
  open()
  await heading('Brokers')
  await onCluster('Local')
  await screen.findByText('Server running, v1')
})

test('starts on the cluster used last', async () => {
  const { unmount } = open('/c/c2/topics')
  await onCluster('Prod, read-only')
  unmount()
  open()
  await onCluster('Prod, read-only')
})

test('starts on the cluster list when there are no clusters', async () => {
  startServer([])
  open()
  await heading('Connect your first cluster', 2)
})

test('says when the server is down', async () => {
  vi.stubGlobal('fetch', vi.fn(async () => Promise.reject(new TypeError('down'))))
  open('/clusters')
  await screen.findByText("Can't reach the Kafscope server. Check that it is running.")
})

test('g then t goes to topics of the same cluster', async () => {
  open('/c/c2/brokers')
  await onCluster('Prod, read-only')
  await userEvent.keyboard('gt')
  await heading('Topics')
  await onCluster('Prod, read-only')
})

test('/ opens search, and choosing a page goes there', async () => {
  open()
  await onCluster('Local')
  await userEvent.keyboard('/')
  await userEvent.type(await searchBox(), 'consum{Enter}')
  await heading('Consumers')
  expect(screen.queryByRole('dialog')).toBeNull()
})

test('search can switch cluster', async () => {
  open()
  await onCluster('Local')
  await userEvent.keyboard('/')
  await userEvent.type(await searchBox(), 'prod{Enter}')
  await onCluster('Prod, read-only')
})

test('the switcher changes cluster and stays on the page', async () => {
  open('/c/c1/topics')
  await userEvent.click(await screen.findByRole('button', { name: 'Cluster: Local' }))
  await userEvent.click(await screen.findByRole('menuitem', { name: /Prod/ }))
  await heading('Topics')
  await onCluster('Prod, read-only')
})

test('typing in search does not trigger page shortcuts', async () => {
  open()
  await heading('Brokers')
  await userEvent.keyboard('/')
  await userEvent.type(await searchBox(), 'gt')
  expect(screen.getByRole('heading', { level: 1, hidden: true }).textContent).toBe('Brokers')
})

test('the theme button switches and remembers the mode', async () => {
  open()
  await userEvent.click(await screen.findByRole('button', { name: 'Switch to light mode' }))
  expect(document.documentElement.classList.contains('dark')).toBe(false)
  expect(localStorage.getItem('kafscope-theme')).toBe('light')
  screen.getByRole('button', { name: 'Switch to dark mode' })
})

test('unknown pages and clusters say so', async () => {
  const { unmount } = open('/nope')
  await heading('Page not found')
  unmount()
  open('/c/nope/topics')
  await heading('This cluster does not exist', 2)
})

test('search finds topics of the current cluster', async () => {
  const user = userEvent.setup()
  startServer([cluster()], { 'GET /clusters/c1/topics?search=ord&pageSize=6': { body: topicPage([topic()]) } })
  open('/c/c1/brokers')
  await screen.findByRole('heading', { name: 'All partitions are in sync' })
  await user.keyboard('{Control>}k{/Control}')
  await user.type(await screen.findByPlaceholderText(/Go to a topic/), 'ord')
  await user.click(await screen.findByText('orders'))
  await screen.findByRole('heading', { name: 'orders' })
})
