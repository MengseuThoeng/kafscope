import { expect, test } from 'vitest'
import { formatBytes, plural } from './format'

test.each([
  [0, '0 B'],
  [1023, '1023 B'],
  [1536, '1.5 KB'],
  [150 * 1024, '150 KB'],
  [5 * 1024 ** 4, '5.0 TB'],
])('formats %d bytes as %s', (bytes, text) => expect(formatBytes(bytes)).toBe(text))

test('plural', () => {
  expect(plural(1, 'topic')).toBe('1 topic')
  expect(plural(1200, 'topic')).toBe('1,200 topics')
})
