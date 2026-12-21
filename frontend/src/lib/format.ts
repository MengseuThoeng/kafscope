const number = new Intl.NumberFormat('en-US')

/** 12345 becomes "12,345". */
export const formatNumber = (n: number) => number.format(n)

/** 1536 becomes "1.5 KB". Units are steps of 1024, as Kafka settings use them. */
export function formatBytes(bytes: number) {
  const units = ['B', 'KB', 'MB', 'GB', 'TB', 'PB']
  let i = 0
  while (bytes >= 1024 && i < units.length - 1) {
    bytes /= 1024
    i++
  }
  return `${bytes.toFixed(i === 0 || bytes >= 100 ? 0 : 1)} ${units[i]}`
}

/** plural(1, 'topic') is "1 topic", plural(2, 'topic') is "2 topics". */
export const plural = (n: number, word: string) => `${formatNumber(n)} ${word}${n === 1 ? '' : 's'}`
