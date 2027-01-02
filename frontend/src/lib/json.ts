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

/**
 * The fields of a JSON object with their values as compact JSON, exactly as they were written.
 * Returns null if the text is not a JSON object.
 */
export function jsonFields(text: string): Map<string, string> | null {
  try {
    JSON.parse(text)
  } catch {
    return null
  }
  const parts = text.match(pattern) ?? []
  if (parts[0] !== '{') return null
  const fields = new Map<string, string>()
  // After the brace, each field is its name, a colon, its value, and a comma or the last brace.
  for (let i = 1; i < parts.length - 1; i++) {
    const name = JSON.parse(parts[i]!) as string
    const start = (i += 2)
    for (let depth = 0; i < parts.length - 1 && (depth > 0 || parts[i] !== ','); i++) {
      if (parts[i] === '{' || parts[i] === '[') depth++
      if (parts[i] === '}' || parts[i] === ']') depth--
    }
    fields.set(name, parts.slice(start, i).join(''))
  }
  return fields
}
