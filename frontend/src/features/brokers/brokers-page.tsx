import { EmptyState, Page } from '@/components/page'

export function BrokersPage() {
  return (
    <Page title="Brokers">
      <EmptyState title="No cluster connected">Brokers, the active controller and cluster health will show here once a cluster is connected.</EmptyState>
    </Page>
  )
}
