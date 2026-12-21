import { EmptyState } from '@/components/page'
import { ClusterPage } from '@/features/clusters/cluster-page'
import { plural } from '@/lib/format'

export function MessagesPage() {
  return (
    <ClusterPage title="Messages">
      {(cluster, status) => (
        <EmptyState title={`Connected to ${cluster.name}`}>
          This cluster has {plural(status.brokers, 'broker')}. The message browser is not built yet.
        </EmptyState>
      )}
    </ClusterPage>
  )
}
