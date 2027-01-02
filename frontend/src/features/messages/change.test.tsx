import { render, screen, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { MemoryRouter } from 'react-router'
import { afterEach, expect, test, vi } from 'vitest'
import { App } from '@/app'
import { cluster, message, messagePage, startServer } from '@/test-server'
import { changedFields, readChange } from './change'

afterEach(() => vi.unstubAllGlobals())

const source = '{"connector":"postgresql","db":"shop","schema":"public","table":"customers"}'
const event = (op: string, before: string, after: string, from = source) =>
  `{"before":${before},"after":${after},"source":${from},"op":"${op}","ts_ms":1}`
const read = (text: string) => readChange({ text, size: text.length, truncated: false })

test('reads events with and without a schema, and decoded ones', () => {
  const text = event('u', '{"id":9007199254740993123,"n":1}', '{"id":9007199254740993124,"n":1}')
  for (const change of [
    read(text),
    read(`{"schema":{"type":"struct"},"payload":${text}}`),
    readChange({ base64: 'AAAA', size: 9, truncated: false, decoded: { schemaId: 1, type: 'avro', text, truncated: false } }),
  ]) {
    expect(change).toMatchObject({ kind: 'update', table: 'public.customers', database: 'postgresql' })
    expect(changedFields(change!)).toEqual([
      // These two are the same number to JSON.parse.
      { name: 'id', before: '9007199254740993123', after: '9007199254740993124', changed: true },
      { name: 'n', before: '1', after: '1', changed: false },
    ])
  }
})

test('reads MongoDB documents, and long values that were not sent', () => {
  const mongo = read(event('c', 'null', JSON.stringify('{"_id":1}'), '{"connector":"mongodb","db":"shop","collection":"carts"}'))
  expect(mongo).toMatchObject({ kind: 'insert', table: 'shop.carts' })
  expect(mongo!.after!.get('_id')).toBe('1')
  const toast = read(event('u', '{"bio":"long"}', '{"bio":"__debezium_unavailable_value"}'))
  expect(changedFields(toast!)[0]!.changed).toBe(false)
})

test('leaves other messages alone', () => {
  for (const text of [
    '{"op":"u","before":{"a":1},"after":{"a":2}}',
    '{"op":"u","source":"web","after":{"a":2}}',
    event('x', 'null', '{"a":1}'),
    event('u', 'null', 'null'),
    event('u', 'null', '{"a":1}').slice(0, -1),
    'plain "op":"u"',
  ])
    expect(read(text)).toBeNull()
  expect(readChange(null)).toBeNull()
})

test('shows what changed in the list and in the message', async () => {
  const user = userEvent.setup()
  startServer([cluster()], {
    'GET /clusters/c1/topics/orders/messages?': {
      body: messagePage([
        message(4, event('u', '{"id":1,"city":"Phnom Penh"}', '{"id":1,"city":"Kep"}')),
        message(3, event('u', 'null', '{"id":1,"city":"Takeo"}')),
        message(2, event('d', '{"id":2,"city":null}', 'null')),
        message(1, '{"plain":true}'),
      ]),
    },
  })
  render(
    <MemoryRouter initialEntries={['/c/c1/messages/orders']}>
      <App />
    </MemoryRouter>,
  )
  await screen.findByText('city: "Phnom Penh" → "Kep"')
  screen.getByText('id: 1, city: "Takeo"')
  screen.getByText('{"plain":true}')

  await user.click(screen.getByRole('button', { name: 'Open message at partition 0, offset 4' }))
  const panel = within(screen.getByRole('dialog', { name: 'Message' }))
  const rows = () => panel.getAllByRole<HTMLTableRowElement>('row').map((r) => [...r.cells].map((c) => c.textContent))
  expect(rows()).toEqual([
    ['Field', 'Before', 'After'],
    ['city', '"Phnom Penh"', '"Kep"'],
  ])
  await user.click(panel.getByRole('button', { name: 'Show 1 unchanged field' }))
  expect(rows()[1]).toEqual(['id', '1', '1'])

  await user.keyboard('j')
  panel.getByText('ALTER TABLE public.customers REPLICA IDENTITY FULL')
  expect(rows()[0]).toEqual(['Field', 'Value'])
  await user.keyboard('j')
  panel.getByText(/may send only the key/)
  expect(rows()[1]).toEqual(['id', '2'])
  await user.keyboard('j')
  expect(panel.queryByRole('heading', { name: 'Change' })).toBeNull()
})
