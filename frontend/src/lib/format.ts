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

/** 604800000 becomes "7 days". Uses the largest unit that gives a short number. */
function formatDuration(ms: number) {
  const units: [string, number][] = [
    ['day', 86_400_000],
    ['hour', 3_600_000],
    ['minute', 60_000],
    ['second', 1000],
  ]
  const [word, size] = units.find(([, size]) => ms >= size)!
  const n = Math.round((ms / size) * 10) / 10
  return `${formatNumber(n)} ${word}${n === 1 ? '' : 's'}`
}

/** Puts large setting values in words, such as "7 days" for retention.ms. Empty if there is nothing to add. */
export function explainSetting(name: string, value: string) {
  if (!/^-?\d+$/.test(value)) return ''
  const n = Number(value)
  if (n === -1 && /(^|\.)retention\.(ms|bytes)$/.test(name) && !name.startsWith('local.')) return 'no limit'
  // Kafka uses the largest possible number to say "never".
  if (n >= Number.MAX_SAFE_INTEGER) return 'no limit'
  if (name.endsWith('.ms') && n >= 1000) return formatDuration(n)
  if (name.endsWith('.bytes') && n >= 1024) return formatBytes(n)
  return ''
}

const pad = (n: number, length = 2) => `${n}`.padStart(length, '0')

/** The value for a datetime-local input, in the time zone of the browser. */
export function toLocalInput(ms: number) {
  const d = new Date(ms)
  const date = `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())}`
  return `${date}T${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`
}

/** Local time with milliseconds, such as "2026-12-21 14:55:07.123". Kafka uses -1 for unknown. */
export const formatTime = (ms: number) =>
  ms < 0 ? 'Unknown' : `${toLocalInput(ms).replace('T', ' ')}.${pad(ms % 1000, 3)}`
