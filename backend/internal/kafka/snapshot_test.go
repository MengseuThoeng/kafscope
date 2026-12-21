package kafka

import (
	"reflect"
	"testing"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kfake"

	"github.com/MengseuThoeng/kafscope/backend/internal/cluster"
)

func TestSummarizeFindsProblems(t *testing.T) {
	t.Parallel()
	part := func(topic string, p, leader int32, replicas, isr []int32) kadm.PartitionDetail {
		return kadm.PartitionDetail{Topic: topic, Partition: p, Leader: leader, Replicas: replicas, ISR: isr}
	}
	s := summarize(kadm.Metadata{
		Cluster: "k", Controller: 1,
		Brokers: kadm.BrokerDetails{{NodeID: 2, Host: "b", Port: 9092}, {NodeID: 1, Host: "a", Port: 9092}},
		Topics: kadm.TopicDetails{
			"orders": {Topic: "orders", Partitions: kadm.PartitionDetails{
				0: part("orders", 0, 1, []int32{1, 2}, []int32{1, 2}),
				1: part("orders", 1, 2, []int32{2, 3}, []int32{2}),
				2: part("orders", 2, -1, []int32{3}, []int32{3}),
			}},
			"__consumer_offsets": {Topic: "__consumer_offsets", IsInternal: true, Partitions: kadm.PartitionDetails{
				0: part("__consumer_offsets", 0, 1, []int32{1}, []int32{1}),
			}},
		},
	})
	if s.Topics != 1 || s.InternalTopics != 1 || s.Partitions != 4 {
		t.Errorf("wrong counts: %+v", s)
	}
	want := []Broker{
		{ID: 1, Online: true, Host: "a", Port: 9092, Leaders: 2, Replicas: 2},
		{ID: 2, Online: true, Host: "b", Port: 9092, Leaders: 1, Replicas: 2},
		{ID: 3, Replicas: 2, OutOfSync: 2},
	}
	if !reflect.DeepEqual(s.Brokers, want) {
		t.Errorf("got brokers %+v", s.Brokers)
	}
	topics := []Topic{
		{Name: "__consumer_offsets", Internal: true, Partitions: 1, Replication: 1},
		{Name: "orders", Partitions: 3, Replication: 2, Offline: 1, UnderReplicated: 1},
	}
	if !reflect.DeepEqual(s.TopicList, topics) {
		t.Errorf("got topics %+v", s.TopicList)
	}
	if len(s.Problems) != 2 || !s.Problems[0].Offline() || len(s.Problems[0].InSync) != 0 || s.Problems[1].Partition != 1 {
		t.Errorf("got problems %+v", s.Problems)
	}
}

func TestCleanVersion(t *testing.T) {
	t.Parallel()
	for guess, want := range map[string]string{"v3.9": "v3.9", "at least v4.1": "v4.1+", "not even v0.8.0": "", "unknown custom version": ""} {
		if got := cleanVersion(guess); got != want {
			t.Errorf("%q: got %q", guess, got)
		}
	}
}

func TestSnapshotWithoutQuorumUsesMetadataController(t *testing.T) {
	t.Parallel()
	p := NewPool()
	defer p.Close()
	cl, err := p.Get(fake(t, kfake.SeedTopics(4, "orders")))
	if err != nil {
		t.Fatal(err)
	}
	s, err := cl.Snapshot(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if s.Controller < 0 || len(s.Brokers) != 2 || s.Topics != 1 || s.Partitions != 4 || len(s.Problems) != 0 {
		t.Fatalf("got %+v", s)
	}
}

func TestPoolSharesAndReplacesClients(t *testing.T) {
	t.Parallel()
	p := NewPool()
	c := cluster.Cluster{ID: "c", BootstrapServers: []string{"a:1"}}
	get := func() *Client {
		cl, err := p.Get(c)
		if err != nil {
			t.Fatal(err)
		}
		return cl
	}
	first := get()
	if get() != first {
		t.Error("the client should be shared")
	}
	c.BootstrapServers = []string{"b:1"}
	second := get()
	if second == first {
		t.Error("changed settings should give a new client")
	}
	p.Drop("c")
	if get() == second {
		t.Error("a dropped client should not come back")
	}
	p.Close()
	if _, err := p.Get(c); err == nil {
		t.Error("a closed pool should fail")
	}
}
