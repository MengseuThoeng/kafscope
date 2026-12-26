package service

import (
	"context"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/MengseuThoeng/kafscope/backend/internal/cluster"
	"github.com/MengseuThoeng/kafscope/backend/internal/kafka"
)

// setupGroups puts 10 messages in each of the 2 partitions of "orders", and
// one in "audit". "billing" has read 4 of partition 0 and 1 of "audit", and
// "shipping" is a running consumer that has read everything.
func setupGroups(t *testing.T) (*Clusters, *Groups) {
	t.Helper()
	clusters, conns, k := setupKafka(t, kfake.SeedTopics(2, "orders"), kfake.SeedTopics(1, "audit"))
	cl, err := kgo.NewClient(kgo.SeedBrokers(k.ListenAddrs()...), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	var records []*kgo.Record
	for i := range 20 {
		records = append(records, &kgo.Record{Topic: "orders", Partition: int32(i % 2), Value: []byte("x")})
	}
	records = append(records, &kgo.Record{Topic: "audit", Value: []byte("x")})
	if err := cl.ProduceSync(t.Context(), records...).FirstErr(); err != nil {
		t.Fatal(err)
	}
	offsets := kadm.Offsets{}
	offsets.Add(kadm.Offset{Topic: "orders", Partition: 0, At: 4, LeaderEpoch: -1})
	offsets.Add(kadm.Offset{Topic: "audit", Partition: 0, At: 0, LeaderEpoch: -1})
	if err := kadm.NewClient(cl).CommitAllOffsets(t.Context(), "billing", offsets); err != nil {
		t.Fatal(err)
	}

	consumer, err := kgo.NewClient(kgo.SeedBrokers(k.ListenAddrs()...), kgo.ConsumerGroup("shipping"),
		kgo.ConsumeTopics("orders"), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(consumer.Close)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	for read := 0; read < 20 && ctx.Err() == nil; {
		read += consumer.PollFetches(ctx).NumRecords()
	}
	if err := consumer.CommitUncommittedOffsets(ctx); err != nil {
		t.Fatal(err)
	}
	return clusters, NewGroups(conns)
}

func TestListGroups(t *testing.T) {
	_, s := setupGroups(t)
	names := func(q GroupQuery) []string {
		t.Helper()
		p, err := s.List(t.Context(), "env-fake", q)
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for _, g := range p.Groups {
			out = append(out, g.Name)
		}
		return out
	}
	for q, want := range map[GroupQuery][]string{
		{}:                     {"billing", "shipping"},
		{Search: "SHIP"}:       {"shipping"},
		{Topic: "audit"}:       {"billing"},
		{Topic: "orders"}:      {"billing", "shipping"},
		{Sort: "-lag"}:         {"billing", "shipping"},
		{Sort: "lag"}:          {"shipping", "billing"},
		{Sort: "-members"}:     {"shipping", "billing"},
		{PageSize: 1, Page: 2}: {"shipping"},
	} {
		if got := names(q); len(got) != len(want) || got[0] != want[0] || got[len(got)-1] != want[len(want)-1] {
			t.Errorf("%+v: got %v, want %v", q, got, want)
		}
	}
	g, err := s.Get(t.Context(), "env-fake", "billing")
	if total, known := g.Lag(); err != nil || total != 6+10+1 || !known {
		t.Errorf("billing lag %d, %v, %v", total, known, err)
	}
	wantCode(t, func() error { _, err := s.Get(t.Context(), "env-fake", "nope"); return err }(), CodeGroupNotFound, "")
}

func TestResetOffsets(t *testing.T) {
	_, s := setupGroups(t)
	ctx, id := t.Context(), "env-fake"
	latest := kafka.Reset{Topic: "orders", To: kafka.ResetLatest}

	plan, err := s.PlanReset(ctx, id, "billing", latest)
	if err != nil || len(plan) != 2 || plan[0].New != 10 || *plan[0].Current != 4 || plan[1].Current != nil {
		t.Fatalf("plan %+v, %v", plan, err)
	}
	_, err = s.Reset(ctx, id, "billing", latest, "Billing")
	wantCode(t, err, CodeInvalid, "confirm")
	_, err = s.Reset(ctx, id, "shipping", latest, "shipping")
	wantCode(t, err, CodeGroupActive, "")
	_, err = s.Reset(ctx, id, "billing", kafka.Reset{To: kafka.ResetShift}, "billing")
	wantCode(t, err, CodeInvalid, "shift")
	_, err = s.PlanReset(ctx, id, "billing", kafka.Reset{Topic: "orders", Partition: new(int32(5)), To: kafka.ResetLatest})
	wantCode(t, err, CodeInvalid, "partition")
	_, err = s.PlanReset(ctx, id, "billing", kafka.Reset{Topic: "gone", To: kafka.ResetLatest})
	wantCode(t, err, CodeTopicNotFound, "")

	// The list is cached, but a reset shows at once.
	before, _ := s.List(ctx, id, GroupQuery{Search: "billing"})
	if _, err := s.Reset(ctx, id, "billing", latest, "billing"); err != nil {
		t.Fatal(err)
	}
	after, _ := s.List(ctx, id, GroupQuery{Search: "billing"})
	if b, _ := before.Groups[0].Lag(); b != 17 {
		t.Errorf("lag before %d", b)
	}
	if a, _ := after.Groups[0].Lag(); a != 1 {
		t.Errorf("lag after %d", a)
	}

	err = s.Delete(ctx, id, "shipping", "shipping")
	wantCode(t, err, CodeGroupActive, "")
	if err := s.Delete(ctx, id, "billing", "billing"); err != nil {
		t.Fatal(err)
	}
	if p, _ := s.List(ctx, id, GroupQuery{}); p.Total != 1 {
		t.Errorf("%d groups after delete", p.Total)
	}
}

func TestReadOnlyKeepsOffsets(t *testing.T) {
	clusters, s := setupGroups(t)
	c, err := clusters.Create(t.Context(), ClusterInput{Cluster: cluster.Cluster{
		Name: "Locked", BootstrapServers: clusters.managed[0].BootstrapServers, ReadOnly: true,
	}})
	if err != nil {
		t.Fatal(err)
	}
	_, err = s.Reset(t.Context(), c.ID, "billing", kafka.Reset{To: kafka.ResetEarliest}, "billing")
	wantCode(t, err, CodeReadOnly, "")
	wantCode(t, s.Delete(t.Context(), c.ID, "billing", "billing"), CodeReadOnly, "")
	if _, err := s.PlanReset(t.Context(), c.ID, "billing", kafka.Reset{To: kafka.ResetEarliest}); err != nil {
		t.Errorf("a preview changes nothing, so it should work: %v", err)
	}
}

func TestShareGroups(t *testing.T) {
	_, s := setupGroups(t)
	ctx := t.Context()
	set := func(name, value string) error {
		return s.Alter(ctx, "env-fake", "workers", map[string]string{name: value}, nil)
	}
	// Kafka would keep settings for groups that don't exist.
	wantCode(t, set("share.auto.offset.reset", "earliest"), CodeGroupNotFound, "")

	c, err := kgo.NewClient(kgo.SeedBrokers(s.conns.clusters.managed[0].BootstrapServers...),
		kgo.ShareGroup("workers"), kgo.ConsumeTopics("orders"))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	go c.PollFetches(ctx)
	var g kafka.Group
	for range 100 {
		g, err = s.Get(ctx, "env-fake", "workers")
		if err == nil && len(g.Offsets) == 2 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if err != nil || !g.Share() || len(g.Members) != 1 || len(g.Offsets) != 2 {
		t.Fatalf("got %+v, %v", g, err)
	}
	if p, err := s.List(ctx, "env-fake", GroupQuery{Topic: "orders"}); err != nil || p.Total != 3 {
		t.Errorf("got %+v, %v", p, err)
	}
	if err := set("share.auto.offset.reset", "earliest"); err != nil {
		t.Fatal(err)
	}
	wantCode(t, set("consumer.session.timeout.ms", "50000"), CodeInvalid, "value")

	wantCode(t, set(kafka.DeadLetterTopic, "dlq.missing"), CodeInvalid, "value")

	first := kafka.Reset{To: kafka.ResetEarliest}
	_, err = s.Reset(ctx, "env-fake", "workers", first, "workers")
	wantCode(t, err, CodeGroupActive, "")
	c.Close()
	for range 100 {
		if g, err = s.Get(ctx, "env-fake", "workers"); err == nil && g.Empty() {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	_, err = s.Reset(ctx, "env-fake", "workers", first, "worker")
	wantCode(t, err, CodeInvalid, "confirm")
	if changes, err := s.Reset(ctx, "env-fake", "workers", first, "workers"); err != nil || len(changes) != 2 {
		t.Fatalf("got %+v, %v", changes, err)
	}
	if g, err = s.Get(ctx, "env-fake", "workers"); err != nil {
		t.Fatal(err)
	}
	if lag, known := g.Lag(); lag != 20 || !known {
		t.Errorf("lag %d, %v", lag, known)
	}
	if err := s.Delete(ctx, "env-fake", "workers", "workers"); err != nil {
		t.Fatal(err)
	}
	_, err = s.Get(ctx, "env-fake", "workers")
	wantCode(t, err, CodeGroupNotFound, "")
}
