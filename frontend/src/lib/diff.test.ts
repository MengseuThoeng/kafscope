import { expect, test } from 'vitest'
import { diffLines } from './diff'

const show = (a: string, b: string) =>
  diffLines(a, b)
    .map((l) => ({ same: ' ', added: '+', removed: '-' })[l.kind] + l.text)
    .join('|')

test('compares texts line by line', () => {
  expect(show('a\nb\nc', 'a\nb\nc')).toBe(' a| b| c')
  expect(show('a\nb\nc', 'a\nx\nc')).toBe(' a|-b|+x| c')
  expect(show('a\nc', 'a\nb\nc')).toBe(' a|+b| c')
  expect(show('a\nb\nb', 'a\nb')).toBe(' a| b|-b')
  expect(show('1\na\n2\nb\n3', '0\na\n2\nc\nb\n4')).toBe('-1|+0| a| 2|+c| b|-3|+4')
})

test('does not hang on huge texts', () => {
  const many = (word: string) => Array.from({ length: 20_000 }, (_, i) => word + i).join('\n')
  const lines = diffLines(many('a'), many('b'))
  expect(lines.filter((l) => l.kind === 'removed')).toHaveLength(20_000)
  expect(lines.filter((l) => l.kind === 'added')).toHaveLength(20_000)
})
