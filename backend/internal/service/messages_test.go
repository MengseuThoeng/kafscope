package service

import (
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"

	"github.com/MengseuThoeng/kafscope/backend/internal/cluster"
	"github.com/MengseuThoeng/kafscope/backend/internal/kafka"
)

func TestMessageQueryRules(t *testing.T) {
	offset, partition, minus, at := int64(5), int32(1), int32(-1), time.Unix(0, 0)
	for _, tc := range []struct {
		q     MessageQuery
		field string // of the expected error
	}{
		{MessageQuery{}, ""},
		{MessageQuery{From: "oldest", Limit: 1000}, ""},
		{MessageQuery{From: "time", Time: &at}, ""},
		{MessageQuery{From: "offset", Offset: &offset, Partition: &partition}, ""},
		{MessageQuery{Limit: 1001}, "limit"},
		{MessageQuery{Limit: -1}, "limit"},
		{MessageQuery{From: "offset", Offset: &offset}, "partition"},
		{MessageQuery{From: "offset", Partition: &partition}, "offset"},
		{MessageQuery{From: "time"}, "time"},
		{MessageQuery{From: "later"}, "from"},
		{MessageQuery{Partition: &minus}, "partition"},
		{MessageQuery{Cursor: "?"}, "cursor"},
		{MessageQuery{Cursor: "bnVsbA"}, "cursor"}, // "null"
	} {
		if _, err := tc.q.validate(); tc.field != "" {
			wantCode(t, err, CodeInvalid, tc.field)
		} else if err != nil {
			t.Errorf("%+v: got %v", tc.q, err)
		}
	}
	if q, _ := (MessageQuery{}).validate(); q.Limit != 100 || q.From != kafka.FromNewest {
		t.Errorf("got %+v", q)
	}
	q, err := MessageQuery{Cursor: encodeCursor(map[int32]int64{3: 42})}.validate()
	if err != nil || q.Positions[3] != 42 {
		t.Errorf("got %+v, %v", q, err)
	}
}

func TestMessageErrors(t *testing.T) {
	_, conns, _ := setupKafka(t, kfake.SeedTopics(1, "orders"))
	s, ctx := NewMessages(conns), t.Context()
	nine := int32(9)
	_, err := s.Browse(ctx, "env-fake", "nope", MessageQuery{})
	wantCode(t, err, CodeTopicNotFound, "")
	_, err = s.Browse(ctx, "env-fake", "orders", MessageQuery{Partition: &nine})
	wantCode(t, err, CodeTopicNotFound, "")
	_, err = s.Get(ctx, "env-fake", "orders", 0, 0)
	wantCode(t, err, CodeMessageNotFound, "")
	_, err = s.Get(ctx, "env-fake", "orders", 9, 0)
	wantCode(t, err, CodeTopicNotFound, "")
	if p, err := s.Browse(ctx, "env-fake", "orders", MessageQuery{}); err != nil || p.Next != "" || p.Stopped != kafka.StopEnd {
		t.Errorf("an empty topic is fine, got %+v, %v", p, err)
	}
}

func TestSendChecksTheTopic(t *testing.T) {
	clusters, conns, _ := setupKafka(t, kfake.SeedTopics(2, "orders"))
	s, ctx := NewMessages(conns), t.Context()
	one := int32(1)
	if sent, err := s.Send(ctx, "env-fake", "orders", kafka.Outgoing{Partition: &one, Value: []byte("x")}); err != nil || sent.Partition != 1 {
		t.Fatalf("sent %+v, %v", sent, err)
	}
	five := int32(5)
	_, err := s.Send(ctx, "env-fake", "orders", kafka.Outgoing{Partition: &five})
	wantCode(t, err, CodeInvalid, "partition")
	_, err = s.Send(ctx, "env-fake", "orders", kafka.Outgoing{Value: make([]byte, maxSendBytes+1)})
	wantCode(t, err, CodeInvalid, "value")
	_, err = s.Send(ctx, "env-fake", "gone", kafka.Outgoing{})
	wantCode(t, err, CodeTopicNotFound, "")

	c, err := clusters.Create(ctx, ClusterInput{Cluster: cluster.Cluster{
		Name: "Locked", BootstrapServers: clusters.managed[0].BootstrapServers, ReadOnly: true,
	}})
	if err != nil {
		t.Fatal(err)
	}
	_, err = s.Send(ctx, c.ID, "orders", kafka.Outgoing{Value: []byte("x")})
	wantCode(t, err, CodeReadOnly, "")
}
