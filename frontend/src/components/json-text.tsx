import { Check, Copy } from 'lucide-react'
import { useState } from 'react'
import type { Token } from '@/lib/json'
import { Button } from './ui/button'

const colors: Record<Token['kind'], string | undefined> = {
  key: undefined,
  string: 'text-success',
  literal: 'text-ring',
  plain: 'text-muted-foreground',
}
// More coloured parts than this make the page slow.
const maxTokens = 20_000

/** JSON in colour, from `formatJson`. */
export function JsonText({ tokens }: { tokens: Token[] }) {
  if (tokens.length > maxTokens) return tokens.map((t) => t.text).join('')
  return tokens.map((t, i) => (
    <span key={i} className={colors[t.kind]}>
      {t.text}
    </span>
  ))
}

export function CopyButton({ label, text }: { label: string; text: string }) {
  const [copied, setCopied] = useState(false)
  // Browsers only offer the clipboard on HTTPS and localhost.
  if (!navigator.clipboard) return null
  return (
    <Button
      variant="ghost"
      size="icon"
      aria-label={copied ? 'Copied' : `Copy ${label.toLowerCase()}`}
      onClick={() => {
        void navigator.clipboard.writeText(text).then(() => {
          setCopied(true)
          setTimeout(() => setCopied(false), 1500)
        })
      }}
    >
      {copied ? <Check /> : <Copy />}
    </Button>
  )
}
