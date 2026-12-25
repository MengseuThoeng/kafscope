package service

import (
	"testing"

	"github.com/twmb/franz-go/pkg/kfake"

	"github.com/MengseuThoeng/kafscope/backend/internal/cluster"
	"github.com/MengseuThoeng/kafscope/backend/internal/kafka"
	"github.com/MengseuThoeng/kafscope/backend/internal/store"
)

// setupKafka returns a service with a fake two-broker Kafka as "env-fake".
func setupKafka(t *testing.T, opts ...kfake.Opt) (*Clusters, *Connections, *kfake.Cluster) {
	t.Helper()
	k, err := kfake.NewCluster(append(opts, kfake.NumBrokers(2))...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(k.Close)
	st, err := store.Open(t.Context(), t.TempDir(), "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	managed := []cluster.Cluster{{ID: "env-fake", Name: "Fake", BootstrapServers: k.ListenAddrs(), Managed: true}}
	clusters := NewClusters(managed, st, kafka.Check, nil)
	pool := kafka.NewPool()
	t.Cleanup(pool.Close)
	return clusters, NewConnections(clusters, pool), k
}

func TestAssess(t *testing.T) {
	behind := kafka.PartitionProblem{Leader: 1}
	offline := kafka.PartitionProblem{Leader: -1}
	for want, problems := range map[Health][]kafka.PartitionProblem{
		Healthy: nil, Degraded: {behind}, Critical: {offline, behind},
	} {
		o := assess(kafka.Snapshot{Problems: problems})
		if o.Health != want || o.OfflinePartitions+o.UnderReplicated != len(problems) {
			t.Errorf("%s: got %+v", want, o)
		}
	}
}

func TestOverviewAndConfigs(t *testing.T) {
	_, conns, _ := setupKafka(t, kfake.SeedTopics(3, "orders"))
	b := NewBrokers(conns)
	o, err := b.Overview(t.Context(), "env-fake")
	if err != nil || o.Health != Healthy || len(o.Brokers) != 2 || o.Partitions != 3 {
		t.Fatalf("got %+v, %v", o, err)
	}
	if _, err := b.Configs(t.Context(), "env-fake", o.Brokers[0].ID); err != nil {
		t.Fatal(err)
	}
	_, err = b.Configs(t.Context(), "env-fake", 99)
	wantCode(t, err, CodeBrokerNotFound, "")
	_, err = b.Overview(t.Context(), "nope")
	wantCode(t, err, CodeNotFound, "")
}

func TestOverviewExplainsClusterThatIsDown(t *testing.T) {
	_, conns, k := setupKafka(t)
	k.Close()
	b := NewBrokers(conns)
	conns.snapshots.timeout /= 10
	_, err := b.Overview(t.Context(), "env-fake")
	wantCode(t, err, CodeUnreachable, "")
}

func TestEditedClusterUsesNewSettings(t *testing.T) {
	clusters, conns, _ := setupKafka(t)
	_, _, other := setupKafka(t, kfake.SeedTopics(1, "a", "b"))
	b := NewBrokers(conns)
	in := ClusterInput{Cluster: cluster.Cluster{Name: "Mine", BootstrapServers: clusters.managed[0].BootstrapServers}}
	c, err := clusters.Create(t.Context(), in)
	if err != nil {
		t.Fatal(err)
	}
	if o, err := b.Overview(t.Context(), c.ID); err != nil || o.Topics != 0 {
		t.Fatalf("got %+v, %v", o, err)
	}
	in.BootstrapServers = other.ListenAddrs()
	if _, err := clusters.Update(t.Context(), c.ID, in); err != nil {
		t.Fatal(err)
	}
	if o, err := b.Overview(t.Context(), c.ID); err != nil || o.Topics != 2 {
		t.Fatalf("the old result was kept: %+v, %v", o, err)
	}
}
