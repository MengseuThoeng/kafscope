import { EmptyState, Page } from '@/components/page'

export function TopicsPage() {
  return (
    <Page title="Topics">
      <EmptyState title="No cluster connected">Topics with their partitions, replicas and settings will show here once a cluster is connected.</EmptyState>
    </Page>
  )
}
