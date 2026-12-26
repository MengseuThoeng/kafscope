package service

import (
	"fmt"
	"strings"
	"testing"

	"github.com/twmb/franz-go/pkg/kfake"

	"github.com/MengseuThoeng/kafscope/backend/internal/cluster"
	"github.com/MengseuThoeng/kafscope/backend/internal/kafka"
)

func TestResend(t *testing.T) {
	clusters, conns, _ := setupKafka(t, kfake.SeedTopics(3, "orders", "other"), kfake.SeedTopics(1, "orders.DLT"))
	s, ctx := NewMessages(conns), t.Context()
	header := func(name, value string) kafka.OutHeader { return kafka.OutHeader{Key: name, Value: []byte(value)} }
	dead := func(headers ...kafka.OutHeader) kafka.Position {
		t.Helper()
		sent, err := s.Send(ctx, "env-fake", "orders.DLT", kafka.Outgoing{Key: []byte("k"), Value: []byte{0, 255}, Headers: headers})
		if err != nil {
			t.Fatal(err)
		}
		return kafka.Position{Partition: sent.Partition, Offset: sent.Offset}
	}
	from := func(topic string) kafka.OutHeader { return header("kafka_dlt-original-topic", topic) }
	good := dead(header("trace", "1"), from("orders"), header("kafka_dlt-original-partition", "\x00\x00\x00\x02"))
	noPartition := dead(from("orders"), header("kafka_dlt-original-partition", "99"))
	unknown := dead(header("trace", "2"))
	missing := dead(from("deleted"))
	itself := dead(from("orders.DLT"))
	expired := kafka.Position{Partition: 0, Offset: 77}
	all := Resend{Messages: []kafka.Position{good, noPartition, unknown, missing, itself, expired}}

	check := func(got ResendResult, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		var reasons []string
		for _, n := range got.NotSent {
			reasons = append(reasons, fmt.Sprint(n.Offset, " ", n.Reason))
		}
		want := "2 Its headers don't say which topic it came from.\n" +
			"3 The topic deleted does not exist. It may have been deleted.\n" +
			"4 Its headers say that it came from this same topic.\n" +
			"77 It no longer exists. It may have expired."
		if strings.Join(reasons, "\n") != want || fmt.Sprint(got.Targets) != "[{orders 2}]" ||
			fmt.Sprint(got.RemovedHeaders) != "[kafka_dlt-original-partition kafka_dlt-original-topic]" {
			t.Errorf("got %+v\n%s", got, strings.Join(reasons, "\n"))
		}
	}
	check(s.PreviewResend(ctx, "env-fake", "orders.DLT", all))
	if p, _ := s.Browse(ctx, "env-fake", "orders", MessageQuery{}); len(p.Messages) != 0 {
		t.Fatal("the preview sent something")
	}
	check(s.Resend(ctx, "env-fake", "orders.DLT", all))
	p, err := s.Browse(ctx, "env-fake", "orders", MessageQuery{From: "oldest"})
	if err != nil || len(p.Messages) != 2 {
		t.Fatalf("got %+v, %v", p, err)
	}
	two := int32(2)
	p, _ = s.Browse(ctx, "env-fake", "orders", MessageQuery{Partition: &two, Where: "headers.trace = 1"})
	if len(p.Messages) != 1 || string(p.Messages[0].Value.Bytes) != "\x00\xff" || len(p.Messages[0].Headers) != 1 {
		t.Errorf("in the original partition: %+v", p.Messages)
	}

	// A chosen topic also takes messages without failure headers.
	r, err := s.Resend(ctx, "env-fake", "orders.DLT", Resend{Messages: []kafka.Position{unknown, missing}, To: "other"})
	if err != nil || len(r.NotSent) != 0 || fmt.Sprint(r.Targets) != "[{other 2}]" {
		t.Errorf("got %+v, %v", r, err)
	}

	for field, r := range map[string]Resend{
		"messages":  {},
		"to":        {Messages: []kafka.Position{good}, To: "orders.DLT"},
		"to ":       {Messages: []kafka.Position{good}, To: "nope"},
		"to  ":      {Messages: []kafka.Position{good}, To: "no spaces"},
		"messages ": {Messages: make([]kafka.Position, maxResend+1)},
	} {
		_, err := s.PreviewResend(ctx, "env-fake", "orders.DLT", r)
		wantCode(t, err, CodeInvalid, strings.TrimSpace(field))
	}
	_, err = s.Resend(ctx, "env-fake", "gone", Resend{Messages: []kafka.Position{good}})
	wantCode(t, err, CodeTopicNotFound, "")

	c, err := clusters.Create(ctx, ClusterInput{Cluster: cluster.Cluster{
		Name: "Locked", BootstrapServers: clusters.managed[0].BootstrapServers, ReadOnly: true,
	}})
	if err != nil {
		t.Fatal(err)
	}
	_, err = s.PreviewResend(ctx, c.ID, "orders.DLT", all)
	wantCode(t, err, CodeReadOnly, "")
	_, err = s.Resend(ctx, c.ID, "orders.DLT", all)
	wantCode(t, err, CodeReadOnly, "")
}

// Sending these back would put an empty message into the topic.
func TestResendWithoutContent(t *testing.T) {
	_, conns, _ := setupKafka(t, kfake.SeedTopics(1, "orders", "other", "dlq.orders"))
	s, ctx := NewMessages(conns), t.Context()
	sent, err := s.Send(ctx, "env-fake", "dlq.orders", kafka.Outgoing{Headers: []kafka.OutHeader{
		{Key: "__dlq.errors.topic", Value: []byte("orders")}, {Key: "__dlq.errors.offset", Value: []byte("3")},
	}})
	if err != nil {
		t.Fatal(err)
	}
	for _, to := range []string{"", "other"} {
		r, err := s.Resend(ctx, "env-fake", "dlq.orders", Resend{To: to, Messages: []kafka.Position{{Partition: sent.Partition, Offset: sent.Offset}}})
		if err != nil || len(r.Targets) != 0 || len(r.NotSent) != 1 || !strings.Contains(r.NotSent[0].Reason, "copy.record.enable") {
			t.Errorf("to %q: got %+v, %v", to, r, err)
		}
	}
}
