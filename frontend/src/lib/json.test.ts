import { expect, test } from 'vitest'
import { formatJson, jsonFields } from './json'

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

test('splits an object into its fields without changing them', () => {
  expect([...jsonFields('{ "id": 9007199254740993123, "a\\"b": {"x": [1, {"y": "},"}]}, "e": {}, "n": null }')!]).toEqual([
    ['id', '9007199254740993123'],
    ['a"b', '{"x":[1,{"y":"},"}]}'],
    ['e', '{}'],
    ['n', 'null'],
  ])
  expect(jsonFields('{}')!.size).toBe(0)
  for (const other of ['[1]', '"{}"', 'null', '{"a":', '']) expect(jsonFields(other)).toBeNull()
})
