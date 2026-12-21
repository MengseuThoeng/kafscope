export interface Token {
  text: string
  kind: 'key' | 'string' | 'literal' | 'plain'
}

const pattern = /"(?:[^"\\]|\\.)*"|[{}[\]:,]|[^\s{}[\]:,"]+/g

/**
 * Indents JSON and marks its parts for colours. Returns null if the text is not JSON.
 *
 * It works on the text, because JSON.parse would round large numbers such as 64-bit IDs.
 */
export function formatJson(text: string): Token[] | null {
  try {
    JSON.parse(text)
  } catch {
    return null
  }
  const parts = text.match(pattern) ?? []
  const out: Token[] = []
  let depth = 0
  const line = () => `\n${'  '.repeat(depth)}`

  parts.forEach((part, i) => {
    const next = parts[i + 1]
    if (part === '{' || part === '[') {
      const empty = next === '}' || next === ']'
      if (!empty) depth++
      out.push({ text: empty ? part : part + line(), kind: 'plain' })
    } else if (part === '}' || part === ']') {
      const empty = parts[i - 1] === '{' || parts[i - 1] === '['
      if (!empty) depth--
      out.push({ text: empty ? part : line() + part, kind: 'plain' })
    } else if (part === ',') {
      out.push({ text: part + line(), kind: 'plain' })
    } else if (part === ':') {
      out.push({ text: ': ', kind: 'plain' })
    } else {
      out.push({ text: part, kind: part[0] !== '"' ? 'literal' : next === ':' ? 'key' : 'string' })
    }
  })
  return out
}
