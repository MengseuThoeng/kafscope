package kafka

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// startTail runs Tail and returns its batches as they arrive.
func startTail(t *testing.T, cl *Client, q TailQuery) (<-chan TailBatch, <-chan error) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	batches, done := make(chan TailBatch, 100), make(chan error, 1)
	go func() { done <- cl.Tail(ctx, "orders", q, func(b TailBatch) error { batches <- b; return nil }) }()
	select {
	case <-batches: // ready
	case err := <-done:
		t.Fatal(err)
	}
	return batches, done
}

func produce(t *testing.T, cl *Client, partition int32, values ...string) {
	t.Helper()
	var records []*kgo.Record
	for _, v := range values {
		records = append(records, &kgo.Record{Topic: "orders", Partition: partition, Value: []byte(v)})
	}
	producer, err := kgo.NewClient(kgo.SeedBrokers(cl.kgo.OptValue(kgo.SeedBrokers).([]string)...), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	if err := producer.ProduceSync(t.Context(), records...).FirstErr(); err != nil {
		t.Fatal(err)
	}
}

// receive collects values until it has n, and fails after a few seconds.
func receive(t *testing.T, batches <-chan TailBatch, n int) (values []string, last TailBatch) {
	t.Helper()
	timeout := time.After(5 * time.Second)
	for len(values) < n {
		select {
		case last = <-batches:
			for _, m := range last.Messages {
				values = append(values, string(m.Value.Bytes))
			}
		case <-timeout:
			t.Fatalf("got only %v", values)
		}
	}
	return values, last
}

func TestTailFollowsNewMessages(t *testing.T) {
	cl := setupMessages(t, 50) // these are old and must not show up
	batches, _ := startTail(t, cl, TailQuery{})
	produce(t, cl, 0, "a")
	produce(t, cl, 3, "b")
	values, last := receive(t, batches, 2)
	if fmt.Sprint(values) != "[a b]" {
		t.Errorf("got %v", values)
	}

	// Continue later from the positions, as after a lost connection.
	produce(t, cl, 1, "c")
	batches, _ = startTail(t, cl, TailQuery{Positions: last.Positions})
	if values, _ := receive(t, batches, 1); values[0] != "c" {
		t.Errorf("got %v", values)
	}
}

func TestTailFilters(t *testing.T) {
	cl := setupMessages(t, 0)
	two := int32(2)
	batches, _ := startTail(t, cl, TailQuery{Partition: &two, Search: "yes"})
	produce(t, cl, 1, "yes, but in partition 1")
	produce(t, cl, 2, "no", "YES here")
	if values, _ := receive(t, batches, 1); fmt.Sprint(values) != "[YES here]" {
		t.Errorf("got %v", values)
	}
}

func TestTailKeepsUpWithFastTopics(t *testing.T) {
	cl := setupMessages(t, 0)
	batches, _ := startTail(t, cl, TailQuery{})
	var values []string
	for i := range MaxTailBatch + 100 {
		values = append(values, fmt.Sprint(i))
	}
	produce(t, cl, 0, values...)
	got, skipped := 0, int64(0)
	for int64(got)+skipped < int64(len(values)) {
		b := <-batches
		got, skipped = got+len(b.Messages), skipped+b.Skipped
		if len(b.Messages) > MaxTailBatch {
			t.Fatalf("a batch has %d messages", len(b.Messages))
		}
	}
	if int64(got)+skipped != int64(len(values)) {
		t.Errorf("got %d and skipped %d of %d", got, skipped, len(values))
	}
}

func TestTailStops(t *testing.T) {
	cl := setupMessages(t, 0)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error)
	go func() { done <- cl.Tail(ctx, "orders", TailQuery{}, func(TailBatch) error { return nil }) }()
	time.Sleep(200 * time.Millisecond)
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("tail did not stop")
	}

	nine := int32(9)
	if err := cl.Tail(t.Context(), "orders", TailQuery{Partition: &nine}, nil); !errors.Is(err, kerr.UnknownTopicOrPartition) {
		t.Errorf("got %v", err)
	}
	stop := errors.New("browser gone")
	if err := cl.Tail(t.Context(), "orders", TailQuery{}, func(TailBatch) error { return stop }); err != stop {
		t.Errorf("got %v", err)
	}
}

func TestTailNoticesDeletedTopics(t *testing.T) {
	cl := setupMessages(t, 0)
	_, done := startTail(t, cl, TailQuery{})
	if err := cl.DeleteTopic(t.Context(), "orders"); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if !errors.Is(err, kerr.UnknownTopicOrPartition) && !errors.Is(err, kerr.UnknownTopicID) {
			t.Errorf("got %v", err)
		}
	case <-time.After(metadataEvery + 10*time.Second):
		t.Fatal("tail did not notice")
	}
}

func TestTailSkipsAheadWhenFarBehind(t *testing.T) {
	cl := setupMessages(t, 0)
	var values []string
	for i := range 5000 {
		values = append(values, fmt.Sprint(i))
	}
	produce(t, cl, 0, values...)
	batches, _ := startTail(t, cl, TailQuery{Positions: map[int32]int64{0: 0}})
	got, skipped, last := 0, int64(0), ""
	for int64(got)+skipped < 5000 {
		b := <-batches
		got, skipped = got+len(b.Messages), skipped+b.Skipped
		if len(b.Messages) > 0 {
			last = string(b.Messages[len(b.Messages)-1].Value.Bytes)
		}
	}
	if skipped < 4000 || last != "4999" {
		t.Errorf("got %d, skipped %d, last %q", got, skipped, last)
	}
}

func TestTailIsNotSlowedDownByIdleBrokers(t *testing.T) {
	cl := setupMessages(t, 0) // 4 partitions on 2 brokers
	batches, _ := startTail(t, cl, TailQuery{})
	for i := range 5 {
		time.Sleep(150 * time.Millisecond)
		start := time.Now()
		produce(t, cl, int32(i%4), "x")
		receive(t, batches, 1)
		if took := time.Since(start); took > 300*time.Millisecond {
			t.Errorf("message %d took %s", i, took)
		}
	}
}

func TestBrowseWorksWhileTailing(t *testing.T) {
	cl := setupMessages(t, 100)
	for range 3 {
		ctx, cancel := context.WithCancel(t.Context())
		go func() { _ = cl.Tail(ctx, "orders", TailQuery{}, func(TailBatch) error { return nil }) }()
		defer cancel()
	}
	deadline := time.Now().Add(metadataEvery + time.Second) // past the first look-up of leaders
	for time.Now().Before(deadline) {
		start := time.Now()
		if r, err := cl.Browse(t.Context(), "orders", BrowseQuery{Limit: 10}); err != nil || len(r.Messages) != 10 {
			t.Fatalf("got %d messages, %v", len(r.Messages), err)
		}
		if took := time.Since(start); took > 400*time.Millisecond {
			t.Errorf("browsing took %s", took)
		}
	}
}
