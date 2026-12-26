import { QueryClient, QueryClientProvider, useQuery } from '@tanstack/react-query'
import { useState } from 'react'
import { Link, Navigate, Route, Routes } from 'react-router'
import { AppShell } from '@/components/app-shell'
import { Page } from '@/components/page'
import { AclsPage } from '@/features/acls/acls-page'
import { AlertsPage } from '@/features/alerts/alerts-page'
import { AuditLogPage } from '@/features/audit/audit-page'
import { AuthGate } from '@/features/auth/auth-gate'
import { UsersPage } from '@/features/auth/users-page'
import { BrokerPage } from '@/features/brokers/broker-page'
import { BrokersPage } from '@/features/brokers/brokers-page'
import { clustersQuery } from '@/features/clusters/api'
import { ClusterDialog } from '@/features/clusters/cluster-form'
import { ClustersPage } from '@/features/clusters/clusters-page'
import { clusterPath, useCurrentCluster } from '@/features/clusters/current-cluster'
import { EditConnectorPage, NewConnectorPage } from '@/features/connect/connector-form'
import { ConnectorPage } from '@/features/connect/connector-page'
import { ConnectorsPage } from '@/features/connect/connectors-page'
import { ConsumersPage } from '@/features/consumers/consumers-page'
import { GroupPage } from '@/features/consumers/group-page'
import { MessagesPage } from '@/features/messages/messages-page'
import { TopicMessagesPage } from '@/features/messages/topic-messages-page'
import { NewSchemaPage, NewVersionPage } from '@/features/schemas/schema-form'
import { SchemaPage } from '@/features/schemas/schema-page'
import { SchemasPage } from '@/features/schemas/schemas-page'
import { TopicPage } from '@/features/topics/topic-page'
import { TopicsPage } from '@/features/topics/topics-page'

function NotFoundPage() {
  return (
    <Page title="Page not found">
      <p className="text-muted-foreground">
        Nothing lives at this address.{' '}
        <Link to="/" className="text-foreground underline underline-offset-4">
          Go to the start page
        </Link>
      </p>
    </Page>
  )
}

/** Opens the last used cluster, or the cluster list when there is none. */
function StartPage() {
  const { isPending } = useQuery(clustersQuery)
  const cluster = useCurrentCluster()
  if (isPending) return null
  return <Navigate to={cluster ? clusterPath(cluster.id, 'brokers') : '/clusters'} replace />
}

/** Needs a router around it. */
export function App() {
  const [queryClient] = useState(() => new QueryClient())
  return (
    <QueryClientProvider client={queryClient}>
      <AuthGate>
        <Routes>
          <Route element={<AppShell />}>
            <Route index element={<StartPage />} />
            <Route path="clusters" element={<ClustersPage />}>
              <Route path="new" element={<ClusterDialog />} />
              <Route path=":clusterId/edit" element={<ClusterDialog />} />
            </Route>
            <Route path="users" element={<UsersPage />} />
            <Route path="audit" element={<AuditLogPage />} />
            <Route path="c/:clusterId/alerts" element={<AlertsPage />} />
            <Route path="c/:clusterId/brokers" element={<BrokersPage />} />
            <Route path="c/:clusterId/brokers/:brokerId" element={<BrokerPage />} />
            <Route path="c/:clusterId/topics" element={<TopicsPage />} />
            <Route path="c/:clusterId/topics/:topic" element={<TopicPage />} />
            <Route path="c/:clusterId/consumers" element={<ConsumersPage />} />
            <Route path="c/:clusterId/consumers/:group" element={<GroupPage />} />
            <Route path="c/:clusterId/acls" element={<AclsPage />} />
            <Route path="c/:clusterId/schemas" element={<SchemasPage />} />
            <Route path="c/:clusterId/schemas/:subject" element={<SchemaPage />} />
            <Route path="c/:clusterId/schemas/:subject/new-version" element={<NewVersionPage />} />
            <Route path="c/:clusterId/new-schema" element={<NewSchemaPage />} />
            <Route path="c/:clusterId/connect" element={<ConnectorsPage />} />
            <Route path="c/:clusterId/connect/new" element={<NewConnectorPage />} />
            <Route path="c/:clusterId/connect/:connect/:name" element={<ConnectorPage />} />
            <Route path="c/:clusterId/connect/:connect/:name/edit" element={<EditConnectorPage />} />
            <Route path="c/:clusterId/messages" element={<MessagesPage />} />
            <Route path="c/:clusterId/messages/:topic" element={<TopicMessagesPage />} />
            <Route path="*" element={<NotFoundPage />} />
          </Route>
        </Routes>
      </AuthGate>
    </QueryClientProvider>
  )
}
