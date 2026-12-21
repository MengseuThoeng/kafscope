import { EmptyState } from '@/components/page'
import { brokerCount } from '@/features/clusters/api'
import { ClusterPage } from '@/features/clusters/cluster-page'

export function MessagesPage() {
  return (
    <ClusterPage title="Messages">
      {(cluster, status) => (
        <EmptyState title={`Connected to ${cluster.name}`}>
          This cluster has {brokerCount(status.brokers)}. The message browser is not built yet.
        </EmptyState>
      )}
    </ClusterPage>
  )
}
