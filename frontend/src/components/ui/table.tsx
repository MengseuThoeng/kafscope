import type { ComponentProps } from 'react'
import { cn } from '@/lib/utils'

/** A table that scrolls sideways on small screens. Set a `min-w-*` class to say when. */
export function Table({ className, ...props }: ComponentProps<'table'>) {
  return (
    // `relative` keeps screen-reader-only text inside the scroll area. Without
    // it, that text makes the whole page wider than the screen.
    <div className="relative overflow-x-auto">
      <table className={cn('w-full text-left', className)} {...props} />
    </div>
  )
}
