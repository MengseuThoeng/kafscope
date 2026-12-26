package service

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"

	"github.com/MengseuThoeng/kafscope/backend/internal/cluster"
	"github.com/MengseuThoeng/kafscope/backend/internal/kafka"
)

func TestListTopics(t *testing.T) {
	names := []string{"Payments", "zeta"}
	for i := range 120 {
		names = append(names, fmt.Sprintf("orders-%03d", i))
	}
	_, conns, _ := setupKafka(t, kfake.SeedTopics(1, names...), kfake.SeedTopics(5, "big"))
	s := NewTopics(conns)
	list := func(q TopicQuery) TopicPage {
		t.Helper()
		p, err := s.List(t.Context(), "env-fake", q)
		if err != nil {
			t.Fatal(err)
		}
		return p
	}

	if p := list(TopicQuery{}); p.Total != 123 || len(p.Topics) != 50 || p.Page != 1 {
		t.Errorf("got %d of %d on page %d", len(p.Topics), p.Total, p.Page)
	}
	if p := list(TopicQuery{Page: 99}); p.Page != 3 || len(p.Topics) != 23 {
		t.Errorf("a page past the end should be the last, got %d on page %d", len(p.Topics), p.Page)
	}
	if p := list(TopicQuery{Search: " PAY "}); p.Total != 1 || p.Topics[0].Name != "Payments" {
		t.Errorf("got %+v", p)
	}
	if p := list(TopicQuery{Search: "nothing"}); p.Total != 0 || p.Page != 1 {
		t.Errorf("got %+v", p)
	}
	if p := list(TopicQuery{Sort: "-partitions"}); p.Topics[0].Name != "big" || p.Topics[1].Name != "Payments" {
		t.Errorf("got %s, %s", p.Topics[0].Name, p.Topics[1].Name)
	}
	if p := list(TopicQuery{Sort: "-name"}); p.Topics[0].Name != "zeta" {
		t.Errorf("got %s", p.Topics[0].Name)
	}
}

func TestTopicLifecycle(t *testing.T) {
	_, conns, _ := setupKafka(t, kfake.SeedTopics(1, "old"))
	s, ctx := NewTopics(conns), t.Context()
	create := func(name string, partitions int32) error {
		return s.Create(ctx, "env-fake", kafka.NewTopic{Name: name, Partitions: partitions, Replication: 1})
	}
	for name, field := range map[string]string{"": "name", "a b": "name", "..": "name"} {
		wantCode(t, create(name, 1), CodeInvalid, field)
	}
	wantCode(t, create("x", 0), CodeInvalid, "partitions")
	wantCode(t, create("old", 1), CodeTopicExists, "name")

	total := func() int {
		p, err := s.List(ctx, "env-fake", TopicQuery{})
		if err != nil {
			t.Fatal(err)
		}
		return p.Total
	}
	if total() != 1 {
		t.Fatal("expected one topic")
	}
	start := time.Now()
	if err := create("new", 3); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(start); took > 2*time.Second {
		t.Errorf("creating took %s, so it did not see the new topic", took)
	}
	if total() != 2 {
		t.Error("the list should show the new topic at once")
	}
	wantCode(t, s.Delete(ctx, "env-fake", "new", "NEW"), CodeInvalid, "confirm")
	_, err := s.Purge(ctx, "env-fake", "new", "")
	wantCode(t, err, CodeInvalid, "confirm")
	wantCode(t, s.Delete(ctx, "env-fake", "nope", "nope"), CodeTopicNotFound, "")
	if err := s.Delete(ctx, "env-fake", "new", "new"); err != nil {
		t.Fatal(err)
	}
	if total() != 1 {
		t.Error("the deleted topic should be gone")
	}
}

func TestReadOnlyRejectsEveryWrite(t *testing.T) {
	clusters, conns, _ := setupKafka(t, kfake.SeedTopics(1, "orders"))
	c, err := clusters.Create(t.Context(), ClusterInput{Cluster: cluster.Cluster{
		Name: "Locked", BootstrapServers: clusters.managed[0].BootstrapServers, ReadOnly: true,
	}})
	if err != nil {
		t.Fatal(err)
	}
	s := NewTopics(conns)
	for name, write := range map[string]func(context.Context) error{
		"create": func(ctx context.Context) error {
			return s.Create(ctx, c.ID, kafka.NewTopic{Name: "x", Partitions: 1, Replication: 1})
		},
		"delete":     func(ctx context.Context) error { return s.Delete(ctx, c.ID, "orders", "orders") },
		"purge":      func(ctx context.Context) error { _, err := s.Purge(ctx, c.ID, "orders", "orders"); return err },
		"partitions": func(ctx context.Context) error { return s.SetPartitions(ctx, c.ID, "orders", 5) },
		"alter": func(ctx context.Context) error {
			return s.Alter(ctx, c.ID, "orders", map[string]string{"retention.ms": "1"}, nil)
		},
	} {
		t.Run(name, func(t *testing.T) { wantCode(t, write(t.Context()), CodeReadOnly, "") })
	}
	if p, err := s.List(t.Context(), c.ID, TopicQuery{}); err != nil || p.Total != 1 {
		t.Errorf("reading should still work, got %+v, %v", p, err)
	}
}

func TestAlterIsVisibleAtOnce(t *testing.T) {
	_, conns, _ := setupKafka(t, kfake.SeedTopics(1, "orders"))
	s, ctx := NewTopics(conns), t.Context()
	isSet := func() bool {
		configs, err := s.Configs(ctx, "env-fake", "orders")
		if err != nil {
			t.Fatal(err)
		}
		return !applied(configs, kafka.SourceTopic, nil, []string{"retention.ms"})
	}
	start := time.Now()
	if err := s.Alter(ctx, "env-fake", "orders", map[string]string{"retention.ms": "5000"}, nil); err != nil || !isSet() {
		t.Errorf("the setting should be set, got %v", err)
	}
	if err := s.Alter(ctx, "env-fake", "orders", nil, []string{"retention.ms"}); err != nil || isSet() {
		t.Errorf("the setting should be reset, got %v", err)
	}
	if took := time.Since(start); took > 2*time.Second {
		t.Errorf("took %s", took)
	}
	wantCode(t, s.Alter(ctx, "env-fake", "orders", nil, nil), CodeInvalid, "")
}
