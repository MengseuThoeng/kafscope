import { ClusterPage } from '@/features/clusters/cluster-page'
import { TopicList } from '@/features/topics/topics-page'

/** Choose a topic to browse. */
export function MessagesPage() {
  return (
    <ClusterPage title="Messages">
      {(cluster) => (
        <>
          <p className="mb-4 text-muted-foreground">Choose a topic to browse its messages.</p>
          <TopicList key={cluster.id} cluster={cluster} linkTo="messages" />
        </>
      )}
    </ClusterPage>
  )
}
