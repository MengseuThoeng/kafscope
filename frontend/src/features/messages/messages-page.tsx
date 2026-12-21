import { EmptyState, Page } from '@/components/page'

export function MessagesPage() {
  return (
    <Page title="Messages">
      <EmptyState title="No cluster connected">Pick a topic and read its messages here once a cluster is connected.</EmptyState>
    </Page>
  )
}
