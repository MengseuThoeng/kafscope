import { EmptyState } from '@/components/page'
import { ClusterPage } from '@/features/clusters/cluster-page'
import { plural } from '@/lib/format'

export function ConsumersPage() {
  return (
    <ClusterPage title="Consumers">
      {(cluster, status) => (
        <EmptyState title={`Connected to ${cluster.name}`}>
          This cluster has {plural(status.brokers, 'broker')}. The consumer group list is not built yet.
        </EmptyState>
      )}
    </ClusterPage>
  )
}
