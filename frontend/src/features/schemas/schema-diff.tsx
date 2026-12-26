import { useMemo, useState } from 'react'
import { diffLines, type DiffLine } from '@/lib/diff'
import { plural } from '@/lib/format'
import { cn } from '@/lib/utils'

const styles: Record<DiffLine['kind'], { sign: string; className: string; words: string }> = {
  same: { sign: ' ', className: 'text-muted-foreground', words: '' },
  added: { sign: '+', className: 'bg-success/12', words: 'Added: ' },
  removed: { sign: '-', className: 'bg-destructive/12', words: 'Removed: ' },
}

// Unchanged lines that stay next to a change.
const context = 3

/** Splits the lines into parts that are shown and long unchanged ones that are folded. */
function split(lines: DiffLine[]) {
  const near = lines.map((_, i) => lines.slice(Math.max(0, i - context), i + context + 1).some((l) => l.kind !== 'same'))
  const parts: { start: number; folded: boolean; lines: DiffLine[] }[] = []
  lines.forEach((line, i) => {
    const last = parts.at(-1)
    if (last && last.folded === !near[i]) last.lines.push(line)
    else parts.push({ start: i, folded: !near[i], lines: [line] })
  })
  // Folding a single line saves nothing.
  return parts.map((p) => ({ ...p, folded: p.folded && p.lines.length > 1 }))
}

/** Two texts as one, with what was removed and added. */
export function SchemaDiff({ before, after }: { before: string; after: string }) {
  const lines = useMemo(() => diffLines(before, after), [before, after])
  const parts = useMemo(() => split(lines), [lines])
  const count = (kind: DiffLine['kind']) => lines.filter((l) => l.kind === kind).length
  const [added, removed] = [count('added'), count('removed')]
  if (added + removed === 0) return <p className="text-muted-foreground">There is no difference.</p>
  return (
    <>
      <p className="mb-2 text-xs text-muted-foreground tabular-nums">
        {plural(added, 'line')} added, {plural(removed, 'line')} removed
      </p>
      <div className="overflow-x-auto rounded-md border bg-background py-2 font-mono text-[13px] leading-relaxed">
        <div className="w-max min-w-full">
          {parts.map((p) => (
            <Part key={`${p.start}-${p.lines.length}`} {...p} />
          ))}
        </div>
      </div>
    </>
  )
}

function Part({ folded, lines }: { folded: boolean; lines: DiffLine[] }) {
  const [open, setOpen] = useState(!folded)
  if (!open) {
    return (
      <button
        type="button"
        className="block w-full bg-muted px-3 py-0.5 text-left font-sans text-xs text-muted-foreground hover:text-foreground"
        onClick={() => setOpen(true)}
      >
        Show {plural(lines.length, 'unchanged line')}
      </button>
    )
  }
  return lines.map((l, i) => {
    const { sign, className, words } = styles[l.kind]
    return (
      // relative, or the hidden words make the page longer.
      <div key={i} className={cn('relative px-3 whitespace-pre', className)}>
        <span aria-hidden="true" className="mr-3 inline-block w-2 select-none">
          {sign}
        </span>
        {words && <span className="sr-only">{words}</span>}
        {l.text}
      </div>
    )
  })
}
