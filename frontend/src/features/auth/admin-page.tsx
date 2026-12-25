import type { ReactNode } from 'react'
import { EmptyState, Page } from '@/components/page'
import { useCan } from './api'

/** A page that only admins may open. */
export function AdminPage({ title, actions, children }: { title: string; actions?: ReactNode; children: ReactNode }) {
  const admin = useCan('admin')
  return (
    <Page title={title} actions={admin && actions}>
      {admin ? children : <EmptyState title="Only admins can open this page">Ask an admin if you need access.</EmptyState>}
    </Page>
  )
}
