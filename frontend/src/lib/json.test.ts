import { expect, test } from 'vitest'
import { formatJson } from './json'

const format = (text: string) => formatJson(text)?.map((t) => t.text).join('')

test('formats like JSON.stringify', () => {
  for (const value of [{ a: 1, b: [true, null, { c: 'x, {"y"}: \\ "' }], d: {}, e: [] }, [], 'text', 12, [[1], [2]]]) {
    expect(format(JSON.stringify(value))).toBe(JSON.stringify(value, null, 2))
  }
})

test('keeps large numbers exactly as they are', () => {
  expect(format('{"id":9007199254740993123,"n":1.10}')).toBe('{\n  "id": 9007199254740993123,\n  "n": 1.10\n}')
})

test('marks keys and strings, and rejects other text', () => {
  expect(formatJson('{"a":"b"}')!.map((t) => t.kind)).toEqual(['plain', 'key', 'plain', 'string', 'plain'])
  expect(formatJson('INFO request {1}')).toBeNull()
  expect(formatJson('')).toBeNull()
})
