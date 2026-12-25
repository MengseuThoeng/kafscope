import { ArrowDown, ArrowUp } from 'lucide-react'
import { useEffect, useEffectEvent, useState, type MouseEvent, type ReactNode } from 'react'
import { useNavigate, useSearchParams } from 'react-router'
import { Button } from '@/components/ui/button'
import { Input } from '@/components/ui/field'
import { formatNumber } from '@/lib/format'

/** Search, sort and page live in the address, so that links and the back button keep them. */
export function useListParams() {
  const [params, setParams] = useSearchParams()
  const change = (name: string, value: string) =>
    setParams(
      (old) => {
        const next = new URLSearchParams(old)
        if (value) next.set(name, value)
        else next.delete(name)
        if (name !== 'page') next.delete('page')
        return next
      },
      { replace: name !== 'page' },
    )
  return [params, change] as const
}

interface SearchFieldProps {
  label: string
  placeholder?: string
  /** The search in the address. */
  value: string
  onSearch: (search: string) => void
}

/**
 * The search of a list. It keeps the typed text itself and passes it on after a
 * short pause: the address updates too late to hold it, and fast typing would lose letters.
 */
export function SearchField({ label, placeholder = 'Search by name', value, onSearch }: SearchFieldProps) {
  const [text, setText] = useState(value)
  const [sent, setSent] = useState(value)
  const [seen, setSeen] = useState(value)
  const search = useEffectEvent(onSearch)

  // The address changed. Unless this field did it, a link or the back button did, so follow it.
  if (value !== seen) {
    setSeen(value)
    if (value !== sent) {
      setText(value)
      setSent(value)
    }
  }

  useEffect(() => {
    if (text === sent) return
    const timer = setTimeout(() => {
      setSent(text)
      search(text)
    }, 250)
    return () => clearTimeout(timer)
  }, [text, sent])

  return (
    <Input
      data-page-search
      type="search"
      aria-label={label}
      placeholder={placeholder}
      className="max-w-xs"
      value={text}
      onChange={(e) => setText(e.target.value)}
    />
  )
}

/** A row that opens a page from anywhere in it. It still needs a link, for the keyboard and new tabs. */
export function LinkRow({ to, children }: { /** Leave out if there is no page to open. */ to?: string; children: ReactNode }) {
  const navigate = useNavigate()
  const open = (e: MouseEvent) => {
    // Links and buttons in the row do their own thing, and selecting text also ends in a click.
    if (!to || (e.target as Element).closest('a, button') || getSelection()?.toString()) return
    void navigate(to)
  }
  return (
    <tr className={to ? 'cursor-pointer' : 'hover:bg-transparent!'} onClick={open}>
      {children}
    </tr>
  )
}

interface SortHeaderProps {
  by: string
  label: string
  /** Aligned right, and sorted from high to low first. */
  numeric?: boolean
  sort: string
  onSort: (sort: string) => void
}

export function SortHeader({ by, label, numeric, sort, onSort }: SortHeaderProps) {
  const direction = sort === by ? 'ascending' : sort === `-${by}` ? 'descending' : undefined
  const next = direction === 'descending' || (!direction && !numeric) ? by : `-${by}`
  const Icon = direction === 'ascending' ? ArrowUp : ArrowDown
  return (
    <th scope="col" aria-sort={direction} className={numeric ? 'text-right' : undefined}>
      <button type="button" onClick={() => onSort(next)} className="inline-flex items-center gap-1 hover:text-foreground">
        {label}
        {direction && <Icon aria-hidden="true" className="size-3" />}
      </button>
    </th>
  )
}

export function Pages({ page: p, onPage }: { page: { total: number; page: number; pageSize: number }; onPage: (page: number) => void }) {
  const last = Math.ceil(p.total / p.pageSize)
  if (last <= 1) return null
  return (
    <nav aria-label="Pages" className="mt-4 flex items-center justify-end gap-2">
      <span className="mr-2 text-xs text-muted-foreground tabular-nums">
        Page {formatNumber(p.page)} of {formatNumber(last)}
      </span>
      <Button variant="outline" disabled={p.page <= 1} onClick={() => onPage(p.page - 1)}>
        Previous
      </Button>
      <Button variant="outline" disabled={p.page >= last} onClick={() => onPage(p.page + 1)}>
        Next
      </Button>
    </nav>
  )
}
