import { EmptyState, Page } from '@/components/page'

export function ConsumersPage() {
  return (
    <Page title="Consumers">
      <EmptyState title="No cluster connected">Consumer groups, their members and lag will show here once a cluster is connected.</EmptyState>
    </Page>
  )
}
