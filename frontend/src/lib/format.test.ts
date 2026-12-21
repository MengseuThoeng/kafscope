import { expect, test } from 'vitest'
import { explainSetting, formatBytes, plural } from './format'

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

test('explains large setting values', () => {
  expect(explainSetting('retention.ms', '604800000')).toBe('7 days')
  expect(explainSetting('retention.ms', '-1')).toBe('no limit')
  expect(explainSetting('local.retention.ms', '-2')).toBe('')
  expect(explainSetting('flush.ms', '9223372036854775807')).toBe('no limit')
  expect(explainSetting('segment.bytes', '1073741824')).toBe('1.0 GB')
  expect(explainSetting('segment.ms', '5400000')).toBe('1.5 hours')
  expect(explainSetting('cleanup.policy', 'delete')).toBe('')
})
