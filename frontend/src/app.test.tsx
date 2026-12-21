import { render, screen } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { MemoryRouter } from 'react-router'
import { afterEach, beforeEach, expect, test, vi } from 'vitest'
import { App } from './app'

beforeEach(() => {
  document.documentElement.classList.add('dark')
  vi.stubGlobal('fetch', vi.fn(async () => Response.json({ status: 'ok', version: 'v1' })))
})
afterEach(() => vi.unstubAllGlobals())

const open = (path = '/') =>
  render(
    <MemoryRouter initialEntries={[path]}>
      <App />
    </MemoryRouter>,
  )
const heading = (name: string) => screen.findByRole('heading', { level: 1, name })

test('starts on brokers and shows the server version', async () => {
  open()
  await heading('Brokers')
  await screen.findByText('Server running, v1')
})

test('says when the server is down', async () => {
  vi.stubGlobal('fetch', vi.fn(async () => Promise.reject(new TypeError('down'))))
  open()
  await screen.findByText('Server not reachable')
})

test('g then t goes to topics', async () => {
  open()
  await userEvent.keyboard('gt')
  await heading('Topics')
})

test('/ opens search, and choosing a page goes there', async () => {
  open()
  await userEvent.keyboard('/')
  await userEvent.type(await screen.findByPlaceholderText('Go to a page or run a command'), 'consum{Enter}')
  await heading('Consumers')
  expect(screen.queryByRole('dialog')).toBeNull()
})

test('typing in search does not trigger page shortcuts', async () => {
  open()
  await userEvent.keyboard('/')
  await userEvent.type(await screen.findByPlaceholderText('Go to a page or run a command'), 'gt')
  expect(screen.getByRole('heading', { level: 1, hidden: true }).textContent).toBe('Brokers')
})

test('the theme button switches and remembers the mode', async () => {
  open()
  await userEvent.click(screen.getByRole('button', { name: 'Switch to light mode' }))
  expect(document.documentElement.classList.contains('dark')).toBe(false)
  expect(localStorage.getItem('kafscope-theme')).toBe('light')
  screen.getByRole('button', { name: 'Switch to dark mode' })
})

test('unknown pages say so', async () => {
  open('/nope')
  await heading('Page not found')
})
