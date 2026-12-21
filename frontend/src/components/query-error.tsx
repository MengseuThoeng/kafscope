import type { ReactNode } from 'react'
import { EmptyState } from './page'
import { Button } from './ui/button'

interface Props {
  title: string
  query: { error: Error | null; isFetching: boolean; refetch: () => unknown }
  /** Extra buttons after "Try again". */
  actions?: ReactNode
}

/** Shown in place of content that failed to load. */
export function QueryError({ title, query, actions }: Props) {
  return (
    <EmptyState
      title={title}
      action={
        <>
          <Button disabled={query.isFetching} onClick={() => void query.refetch()}>
            {query.isFetching ? 'Trying again' : 'Try again'}
          </Button>
          {actions}
        </>
      }
    >
      {query.error?.message}
    </EmptyState>
  )
}
