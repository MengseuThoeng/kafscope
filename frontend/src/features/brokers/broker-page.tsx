import { useQuery } from '@tanstack/react-query'
import { Link, useParams } from 'react-router'
import { ConfigTable } from '@/components/config-table'
import { QueryError } from '@/components/query-error'
import { Button } from '@/components/ui/button'
import { ClusterPage } from '@/features/clusters/cluster-page'
import { clusterPath } from '@/features/clusters/current-cluster'
import { brokerConfigsQuery } from './api'

export function BrokerPage() {
  const { brokerId = '' } = useParams()
  return (
    <ClusterPage title={`Broker ${brokerId}`} parent={{ label: 'Brokers', page: 'brokers' }}>
      {(cluster) => <BrokerConfigs key={`${cluster.id}/${brokerId}`} clusterId={cluster.id} brokerId={brokerId} />}
    </ClusterPage>
  )
}

function BrokerConfigs({ clusterId, brokerId }: { clusterId: string; brokerId: string }) {
  const configs = useQuery(brokerConfigsQuery(clusterId, brokerId))
  if (configs.data) {
    return (
      <>
        <h2 className="mb-3 font-semibold">Settings</h2>
        <ConfigTable configs={configs.data} />
      </>
    )
  }
  if (configs.isError) {
    return (
      <QueryError
        title={`Can't read the settings of broker ${brokerId}`}
        query={configs}
        actions={
          <Button asChild variant="outline">
            <Link to={clusterPath(clusterId, 'brokers')}>All brokers</Link>
          </Button>
        }
      />
    )
  }
  return (
    <p role="status" className="py-2 text-muted-foreground">
      Reading settings
    </p>
  )
}
