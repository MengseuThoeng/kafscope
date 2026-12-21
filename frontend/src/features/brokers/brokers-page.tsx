import { EmptyState } from '@/components/page'
import { brokerCount } from '@/features/clusters/api'
import { ClusterPage } from '@/features/clusters/cluster-page'

export function BrokersPage() {
  return (
    <ClusterPage title="Brokers">
      {(cluster, status) => (
        <EmptyState title={`Connected to ${cluster.name}`}>
          This cluster has {brokerCount(status.brokers)}. The broker list is not built yet.
        </EmptyState>
      )}
    </ClusterPage>
  )
}
