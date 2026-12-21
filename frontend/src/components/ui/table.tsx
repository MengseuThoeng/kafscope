import type { ComponentProps } from 'react'
import { cn } from '@/lib/utils'

// Styles the cells here, so that pages only write plain rows.
const tableClass = [
  'w-full text-left',
  '[&_th]:h-8 [&_th]:pr-6 [&_th]:text-xs [&_th]:font-medium [&_th]:whitespace-nowrap [&_th]:text-muted-foreground',
  '[&_td]:py-2.5 [&_td]:pr-6 [&_td]:align-baseline',
  '[&_tr]:border-b [&_tbody_tr]:hover:bg-muted/50',
  '[&_:is(th,td):last-child]:pr-1',
].join(' ')

/** A table that scrolls sideways on small screens. Set a `min-w-*` class to say when. */
export function Table({ className, ...props }: ComponentProps<'table'>) {
  return (
    // `relative` keeps screen-reader-only text inside the scroll area. Without
    // it, that text makes the whole page wider than the screen.
    <div className="relative overflow-x-auto">
      <table className={cn(tableClass, className)} {...props} />
    </div>
  )
}
